//! Project scope persistence, transactional narrowing checks, and child-subtask validation.

use dispatch_core::{OrgId, PolicyError, ProductId, ProductPolicy, ProjectId, ProjectScope};
use sqlx::Row;

use crate::db::{DbError, map_write_error};

use super::codec::{build_policy_scope, encode_actions, encode_repos};
use super::product_policies::get_product_policy_in_tx;
use super::products::lock_product_exists_for_share_in_tx;
use super::repository::PolicyRepository;

impl PolicyRepository {
    /// Inserts or updates a [`ProjectScope`] after locking and verifying it narrows its authoritative
    /// [`ProductPolicy`] (`FOR SHARE`) and verifying existing direct top-level child
    /// [`SubtaskScope`](dispatch_core::SubtaskScope) rows still narrow the updated project scope.
    pub async fn upsert_project_scope(&self, project_scope: &ProjectScope) -> Result<(), DbError> {
        let mut tx = self.pool.begin().await?;
        upsert_project_scope_in_tx(&mut tx, project_scope).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn get_project_scope(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectScope>, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let scope = get_project_scope_in_tx(&mut tx, org_id, project_id, false).await?;
        tx.commit().await?;
        Ok(scope)
    }
}

pub(crate) async fn upsert_project_scope_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    project_scope: &ProjectScope,
) -> Result<(), DbError> {
    lock_product_exists_for_share_in_tx(tx, project_scope.org_id(), project_scope.product_id())
        .await?;
    let product = get_product_policy_in_tx(tx, None, project_scope.product_id(), true)
        .await?
        .ok_or_else(|| DbError::NotFound {
            entity: "product_policy",
            id: project_scope.product_id().to_string(),
        })?;
    project_scope.validate_against_product(&product)?;

    let repos = encode_repos(project_scope.scope());
    let actions = encode_actions(project_scope.scope());

    let res = sqlx::query(
        r#"
        INSERT INTO project_scopes (
            project_id,
            org_id,
            product_id,
            allowed_repositories,
            allowed_actions
        )
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (project_id) DO UPDATE SET
            allowed_repositories = EXCLUDED.allowed_repositories,
            allowed_actions = EXCLUDED.allowed_actions,
            updated_at = NOW()
        WHERE project_scopes.org_id = EXCLUDED.org_id
          AND project_scopes.product_id = EXCLUDED.product_id
        "#,
    )
    .bind(project_scope.project_id().as_str())
    .bind(project_scope.org_id().as_str())
    .bind(project_scope.product_id().as_str())
    .bind(&repos)
    .bind(&actions)
    .execute(&mut **tx)
    .await
    .map_err(map_write_error)?;

    if res.rows_affected() == 0 {
        return Err(DbError::Conflict(format!(
            "project scope `{}` org/product binding mismatch",
            project_scope.project_id()
        )));
    }

    sqlx::query("DELETE FROM project_scope_environments WHERE project_id = $1")
        .bind(project_scope.project_id().as_str())
        .execute(&mut **tx)
        .await?;

    for env in project_scope.scope().environments() {
        sqlx::query(
            r#"
            INSERT INTO project_scope_environments (
                project_id,
                environment_name,
                environment_tier
            )
            VALUES ($1, $2, $3)
            "#,
        )
        .bind(project_scope.project_id().as_str())
        .bind(env.name())
        .bind(env.tier().as_str())
        .execute(&mut **tx)
        .await
        .map_err(map_write_error)?;
    }

    // Verify existing direct top-level subtasks still narrow the updated project scope.
    let child_subtasks = sqlx::query(
        r#"
        SELECT ticket_id, allowed_repositories, allowed_actions
        FROM subtask_scopes
        WHERE org_id = $1
          AND product_id = $2
          AND project_id = $3
          AND parent_ticket_id IS NULL
        ORDER BY ticket_id ASC
        FOR SHARE
        "#,
    )
    .bind(project_scope.org_id().as_str())
    .bind(project_scope.product_id().as_str())
    .bind(project_scope.project_id().as_str())
    .fetch_all(&mut **tx)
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
        .fetch_all(&mut **tx)
        .await?;
        let child_scope = build_policy_scope(
            child_row.try_get::<Vec<String>, _>("allowed_repositories")?,
            &env_rows,
            child_row.try_get::<Vec<String>, _>("allowed_actions")?,
        )?;
        child_scope.validate_narrowing(project_scope.scope())?;
    }

    Ok(())
}

pub(super) async fn get_project_scope_with_product_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    project_id: &ProjectId,
    product: &ProductPolicy,
    for_share: bool,
) -> Result<Option<ProjectScope>, DbError> {
    let sql = if for_share {
        r#"
        SELECT
            project_id,
            org_id,
            product_id,
            allowed_repositories,
            allowed_actions
        FROM project_scopes
        WHERE project_id = $1
        FOR SHARE
        "#
    } else {
        r#"
        SELECT
            project_id,
            org_id,
            product_id,
            allowed_repositories,
            allowed_actions
        FROM project_scopes
        WHERE project_id = $1
        "#
    };

    let row = sqlx::query(sql)
        .bind(project_id.as_str())
        .fetch_optional(&mut **tx)
        .await?;

    let Some(row) = row else {
        return Ok(None);
    };

    let env_rows = sqlx::query(
        r#"
        SELECT environment_name, environment_tier
        FROM project_scope_environments
        WHERE project_id = $1
        ORDER BY environment_name ASC
        "#,
    )
    .bind(project_id.as_str())
    .fetch_all(&mut **tx)
    .await?;

    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let product_id = ProductId::new(row.try_get::<String, _>("product_id")?)?;
    if product.org_id != org_id {
        return Err(PolicyError::OrgMismatch {
            expected: product.org_id.clone(),
            actual: org_id,
        }
        .into());
    }
    if product.product_id != product_id {
        return Err(PolicyError::ProductMismatch {
            expected: product.product_id.clone(),
            actual: product_id,
        }
        .into());
    }

    let policy_scope = build_policy_scope(
        row.try_get::<Vec<String>, _>("allowed_repositories")?,
        &env_rows,
        row.try_get::<Vec<String>, _>("allowed_actions")?,
    )?;

    Ok(Some(ProjectScope::derive(
        ProjectId::new(row.try_get::<String, _>("project_id")?)?,
        product,
        policy_scope,
    )?))
}

pub(super) async fn get_project_scope_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    project_id: &ProjectId,
    for_share: bool,
) -> Result<Option<ProjectScope>, DbError> {
    let product_row =
        sqlx::query("SELECT product_id FROM project_scopes WHERE org_id = $1 AND project_id = $2")
            .bind(org_id.as_str())
            .bind(project_id.as_str())
            .fetch_optional(&mut **tx)
            .await?;
    let Some(product_row) = product_row else {
        return Ok(None);
    };
    let product_id = ProductId::new(product_row.try_get::<String, _>("product_id")?)?;
    let product = get_product_policy_in_tx(tx, Some(org_id), &product_id, for_share)
        .await?
        .ok_or_else(|| DbError::NotFound {
            entity: "product_policy",
            id: product_id.to_string(),
        })?;
    get_project_scope_with_product_in_tx(tx, project_id, &product, for_share).await
}
