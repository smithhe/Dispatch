//! Subtask scope persistence, top-down ancestor locking, and narrowing chain reconstruction.

use std::collections::BTreeSet;

use dispatch_core::{
    OrgId, PolicyError, PolicyScope, ProductId, ProjectId, ProjectScope, SubtaskScope, TicketId,
};
use sqlx::Row;

use crate::db::{DbError, map_write_error};

use super::codec::{build_policy_scope, encode_actions, encode_repos};
use super::product_policies::get_product_policy_in_tx;
use super::products::lock_product_exists_for_share_in_tx;
use super::project_scopes::{get_project_scope_in_tx, get_project_scope_with_product_in_tx};
use super::repository::PolicyRepository;

impl PolicyRepository {
    /// Inserts or updates a [`SubtaskScope`] under deterministic top-down `FOR SHARE` locks
    /// (`product_policies` -> `project_scopes` -> ancestor `subtask_scopes` -> self -> direct child
    /// `subtask_scopes`), validating narrowing against both ancestors and existing direct children.
    pub async fn upsert_subtask_scope(&self, subtask_scope: &SubtaskScope) -> Result<(), DbError> {
        let mut tx = self.pool.begin().await?;

        // Lock top-down: products -> product_policies -> project_scopes -> tickets -> ancestor subtask_scopes.
        lock_product_exists_for_share_in_tx(
            &mut tx,
            subtask_scope.org_id(),
            subtask_scope.product_id(),
        )
        .await?;
        let product = get_product_policy_in_tx(&mut tx, None, subtask_scope.product_id(), true)
            .await?
            .ok_or_else(|| DbError::NotFound {
                entity: "product_policy",
                id: subtask_scope.product_id().to_string(),
            })?;
        let project_scope = get_project_scope_with_product_in_tx(
            &mut tx,
            subtask_scope.project_id(),
            &product,
            true,
        )
        .await?
        .ok_or_else(|| DbError::NotFound {
            entity: "project_scope",
            id: subtask_scope.project_id().to_string(),
        })?;

        let ticket_row = sqlx::query(
            r#"
            SELECT parent_ticket_id
            FROM tickets
            WHERE id = $1 AND org_id = $2 AND product_id = $3 AND project_id = $4
            FOR SHARE
            "#,
        )
        .bind(subtask_scope.ticket_id().as_str())
        .bind(subtask_scope.org_id().as_str())
        .bind(subtask_scope.product_id().as_str())
        .bind(subtask_scope.project_id().as_str())
        .fetch_optional(&mut *tx)
        .await?;
        let Some(ticket_row) = ticket_row else {
            return Err(DbError::NotFound {
                entity: "ticket",
                id: subtask_scope.ticket_id().to_string(),
            });
        };
        let persisted_parent = ticket_row
            .try_get::<Option<String>, _>("parent_ticket_id")?
            .map(TicketId::new)
            .transpose()?;
        if persisted_parent.as_ref() != subtask_scope.parent_ticket_id() {
            return Err(PolicyError::ParentSubtaskMismatch {
                ticket_id: subtask_scope.ticket_id().clone(),
                expected: persisted_parent,
                actual: subtask_scope.parent_ticket_id().cloned(),
            }
            .into());
        }

        if subtask_scope.parent_ticket_id().is_some() {
            // Lock and validate ancestors strictly top-down (root subtask -> immediate parent)
            // using the already-locked `project_scope`.
            let parent_scope = load_locked_ancestor_chain_top_down(
                &mut tx,
                subtask_scope.ancestor_ticket_ids(),
                &project_scope,
            )
            .await?;
            subtask_scope.validate_against_parent(&parent_scope)?;
        } else {
            subtask_scope.validate_against_project(&project_scope)?;
        }

        let ancestors: Vec<String> = subtask_scope
            .ancestor_ticket_ids()
            .iter()
            .map(|id| id.as_str().to_string())
            .collect();
        let repos = encode_repos(subtask_scope.scope());
        let actions = encode_actions(subtask_scope.scope());

        let res = sqlx::query(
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
            ON CONFLICT (ticket_id) DO UPDATE SET
                parent_ticket_id = EXCLUDED.parent_ticket_id,
                ancestor_ticket_ids = EXCLUDED.ancestor_ticket_ids,
                allowed_repositories = EXCLUDED.allowed_repositories,
                allowed_actions = EXCLUDED.allowed_actions,
                updated_at = NOW()
            WHERE subtask_scopes.org_id = EXCLUDED.org_id
              AND subtask_scopes.product_id = EXCLUDED.product_id
              AND subtask_scopes.project_id = EXCLUDED.project_id
            "#,
        )
        .bind(subtask_scope.ticket_id().as_str())
        .bind(subtask_scope.org_id().as_str())
        .bind(subtask_scope.product_id().as_str())
        .bind(subtask_scope.project_id().as_str())
        .bind(subtask_scope.parent_ticket_id().map(TicketId::as_str))
        .bind(&ancestors)
        .bind(&repos)
        .bind(&actions)
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        if res.rows_affected() == 0 {
            return Err(DbError::Conflict(format!(
                "subtask scope `{}` org/product/project binding mismatch",
                subtask_scope.ticket_id()
            )));
        }

        sqlx::query("DELETE FROM subtask_scope_environments WHERE ticket_id = $1")
            .bind(subtask_scope.ticket_id().as_str())
            .execute(&mut *tx)
            .await?;

        for env in subtask_scope.scope().environments() {
            sqlx::query(
                r#"
                INSERT INTO subtask_scope_environments (
                    ticket_id,
                    environment_name,
                    environment_tier
                )
                VALUES ($1, $2, $3)
                "#,
            )
            .bind(subtask_scope.ticket_id().as_str())
            .bind(env.name())
            .bind(env.tier().as_str())
            .execute(&mut *tx)
            .await
            .map_err(map_write_error)?;
        }

        // Verify existing direct child subtasks still narrow the updated subtask scope.
        let child_subtasks = sqlx::query(
            r#"
            SELECT ticket_id, allowed_repositories, allowed_actions
            FROM subtask_scopes
            WHERE parent_ticket_id = $1
            ORDER BY ticket_id ASC
            FOR SHARE
            "#,
        )
        .bind(subtask_scope.ticket_id().as_str())
        .fetch_all(&mut *tx)
        .await?;

        for child_row in child_subtasks {
            let child_ticket_id: String = child_row.try_get("ticket_id")?;
            let env_rows = sqlx::query(
                r#"
                SELECT environment_name, environment_tier
                FROM subtask_scope_environments
                WHERE ticket_id = $1
                ORDER BY environment_name ASC
                "#,
            )
            .bind(&child_ticket_id)
            .fetch_all(&mut *tx)
            .await?;
            let child_scope = build_policy_scope(
                child_row.try_get::<Vec<String>, _>("allowed_repositories")?,
                &env_rows,
                child_row.try_get::<Vec<String>, _>("allowed_actions")?,
            )?;
            child_scope.validate_narrowing(subtask_scope.scope())?;
        }

        tx.commit().await?;
        Ok(())
    }

    pub async fn get_subtask_scope(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<SubtaskScope>, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let scope = get_subtask_scope_in_tx(&mut tx, org_id, ticket_id).await?;
        tx.commit().await?;
        Ok(scope)
    }
}

struct RawSubtaskRow {
    ticket_id: TicketId,
    org_id: OrgId,
    product_id: ProductId,
    project_id: ProjectId,
    parent_ticket_id: Option<TicketId>,
    ancestor_ticket_ids: Vec<TicketId>,
    scope: PolicyScope,
}

async fn fetch_subtask_row_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    ticket_id: &TicketId,
    for_share: bool,
) -> Result<Option<RawSubtaskRow>, DbError> {
    let sql = if for_share {
        r#"
        SELECT
            s.ticket_id,
            s.org_id,
            s.product_id,
            s.project_id,
            s.parent_ticket_id,
            t.parent_ticket_id AS ticket_parent_ticket_id,
            s.ancestor_ticket_ids,
            s.allowed_repositories,
            s.allowed_actions
        FROM subtask_scopes s
        INNER JOIN tickets t
            ON t.id = s.ticket_id
           AND t.org_id = s.org_id
           AND t.product_id = s.product_id
           AND t.project_id = s.project_id
        WHERE s.org_id = $1 AND s.ticket_id = $2
        FOR SHARE OF s
        "#
    } else {
        r#"
        SELECT
            s.ticket_id,
            s.org_id,
            s.product_id,
            s.project_id,
            s.parent_ticket_id,
            t.parent_ticket_id AS ticket_parent_ticket_id,
            s.ancestor_ticket_ids,
            s.allowed_repositories,
            s.allowed_actions
        FROM subtask_scopes s
        INNER JOIN tickets t
            ON t.id = s.ticket_id
           AND t.org_id = s.org_id
           AND t.product_id = s.product_id
           AND t.project_id = s.project_id
        WHERE s.org_id = $1 AND s.ticket_id = $2
        "#
    };

    let row = sqlx::query(sql)
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_optional(&mut **tx)
        .await?;

    let Some(row) = row else {
        return Ok(None);
    };

    let env_rows = sqlx::query(
        r#"
        SELECT environment_name, environment_tier
        FROM subtask_scope_environments
        WHERE ticket_id = $1
        ORDER BY environment_name ASC
        "#,
    )
    .bind(ticket_id.as_str())
    .fetch_all(&mut **tx)
    .await?;

    let parsed_ticket_id = TicketId::new(row.try_get::<String, _>("ticket_id")?)?;
    let parent_ticket_id = row
        .try_get::<Option<String>, _>("parent_ticket_id")?
        .map(TicketId::new)
        .transpose()?;
    let ticket_parent_ticket_id = row
        .try_get::<Option<String>, _>("ticket_parent_ticket_id")?
        .map(TicketId::new)
        .transpose()?;
    if parent_ticket_id != ticket_parent_ticket_id {
        return Err(PolicyError::ParentSubtaskMismatch {
            ticket_id: parsed_ticket_id,
            expected: ticket_parent_ticket_id,
            actual: parent_ticket_id,
        }
        .into());
    }
    let ancestor_raw: Vec<String> = row.try_get("ancestor_ticket_ids")?;
    let mut ancestor_ticket_ids = Vec::with_capacity(ancestor_raw.len());
    for anc in ancestor_raw {
        ancestor_ticket_ids.push(TicketId::new(anc)?);
    }
    let scope = build_policy_scope(
        row.try_get::<Vec<String>, _>("allowed_repositories")?,
        &env_rows,
        row.try_get::<Vec<String>, _>("allowed_actions")?,
    )?;

    Ok(Some(RawSubtaskRow {
        ticket_id: parsed_ticket_id,
        org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
        product_id: ProductId::new(row.try_get::<String, _>("product_id")?)?,
        project_id: ProjectId::new(row.try_get::<String, _>("project_id")?)?,
        parent_ticket_id,
        ancestor_ticket_ids,
        scope,
    }))
}

/// Locks and reconstructs an ancestor chain strictly top-down (root subtask -> immediate parent)
/// under `FOR SHARE` using an already-locked [`ProjectScope`].
async fn load_locked_ancestor_chain_top_down(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ancestor_ticket_ids: &[TicketId],
    project_scope: &ProjectScope,
) -> Result<SubtaskScope, DbError> {
    let mut rows_top_down = Vec::with_capacity(ancestor_ticket_ids.len());
    for ancestor_id in ancestor_ticket_ids.iter().rev() {
        let row = fetch_subtask_row_in_tx(tx, project_scope.org_id(), ancestor_id, true)
            .await?
            .ok_or_else(|| DbError::NotFound {
                entity: "subtask_scope",
                id: ancestor_id.to_string(),
            })?;
        rows_top_down.push(row);
    }
    reconstruct_subtask_chain(rows_top_down, project_scope)
}

async fn get_subtask_scope_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    ticket_id: &TicketId,
) -> Result<Option<SubtaskScope>, DbError> {
    let mut chain_bottom_up: Vec<RawSubtaskRow> = Vec::new();
    let mut visited = BTreeSet::new();
    let mut cursor = Some(ticket_id.clone());

    while let Some(current_id) = cursor {
        if !visited.insert(current_id.clone()) {
            return Err(PolicyError::SelfParentSubtask(current_id).into());
        }
        let Some(parsed) = fetch_subtask_row_in_tx(tx, org_id, &current_id, false).await? else {
            if chain_bottom_up.is_empty() {
                return Ok(None);
            }
            return Err(DbError::NotFound {
                entity: "subtask_scope",
                id: current_id.to_string(),
            });
        };
        cursor = parsed.parent_ticket_id.clone();
        chain_bottom_up.push(parsed);
    }

    chain_bottom_up.reverse();
    let root_project_id = chain_bottom_up[0].project_id.clone();
    let project_scope = get_project_scope_in_tx(tx, org_id, &root_project_id, false)
        .await?
        .ok_or_else(|| DbError::NotFound {
            entity: "project_scope",
            id: root_project_id.to_string(),
        })?;

    Ok(Some(reconstruct_subtask_chain(
        chain_bottom_up,
        &project_scope,
    )?))
}

fn reconstruct_subtask_chain(
    rows_top_down: Vec<RawSubtaskRow>,
    project_scope: &ProjectScope,
) -> Result<SubtaskScope, DbError> {
    let mut iter = rows_top_down.into_iter();
    let root = iter
        .next()
        .ok_or_else(|| DbError::InvalidData("empty subtask ancestor chain".to_string()))?;

    if root.org_id != *project_scope.org_id() {
        return Err(PolicyError::OrgMismatch {
            expected: project_scope.org_id().clone(),
            actual: root.org_id,
        }
        .into());
    }
    if root.product_id != *project_scope.product_id() {
        return Err(PolicyError::ProductMismatch {
            expected: project_scope.product_id().clone(),
            actual: root.product_id,
        }
        .into());
    }
    if root.project_id != *project_scope.project_id() {
        return Err(PolicyError::ProjectMismatch {
            expected: project_scope.project_id().clone(),
            actual: root.project_id,
        }
        .into());
    }
    if root.parent_ticket_id.is_some() || !root.ancestor_ticket_ids.is_empty() {
        return Err(PolicyError::ParentSubtaskMismatch {
            ticket_id: root.ticket_id,
            expected: None,
            actual: root.parent_ticket_id,
        }
        .into());
    }

    let mut current = SubtaskScope::derive(root.ticket_id, project_scope, root.scope)?;
    for child in iter {
        if child.org_id != *current.org_id() {
            return Err(PolicyError::OrgMismatch {
                expected: current.org_id().clone(),
                actual: child.org_id,
            }
            .into());
        }
        if child.product_id != *current.product_id() {
            return Err(PolicyError::ProductMismatch {
                expected: current.product_id().clone(),
                actual: child.product_id,
            }
            .into());
        }
        if child.project_id != *current.project_id() {
            return Err(PolicyError::ProjectMismatch {
                expected: current.project_id().clone(),
                actual: child.project_id,
            }
            .into());
        }
        if child.parent_ticket_id.as_ref() != Some(current.ticket_id()) {
            return Err(PolicyError::ParentSubtaskMismatch {
                ticket_id: child.ticket_id,
                expected: Some(current.ticket_id().clone()),
                actual: child.parent_ticket_id,
            }
            .into());
        }
        let next = current.narrow_child(child.ticket_id.clone(), child.scope)?;
        if next.ancestor_ticket_ids() != child.ancestor_ticket_ids.as_slice() {
            return Err(DbError::InvalidData(format!(
                "persisted ancestor_ticket_ids mismatch for subtask `{}`",
                child.ticket_id
            )));
        }
        current = next;
    }

    Ok(current)
}
