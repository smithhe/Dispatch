//! Product policy persistence, atomic product creation with policy, and child-scope validation.

use dispatch_core::{
    ExecutionGuardrails, OrgId, PolicyError, Product, ProductId, ProductPolicy, ProjectGuardrails,
};
use sqlx::Row;

use crate::db::{DbError, map_write_error};

use super::codec::{build_policy_scope, encode_actions, encode_repos};
use super::products::{ProductRecord, lock_product_exists_for_share_in_tx, map_product_record_row};
use super::repository::PolicyRepository;

impl PolicyRepository {
    /// Creates a first-class [`Product`] and its initial attached [`ProductPolicy`] atomically
    /// under top-down locks (`organizations` -> `products` -> `product_policies`).
    pub async fn create_product_with_policy(
        &self,
        product: &Product,
        policy: &ProductPolicy,
        auto_merge_repos: &[String],
    ) -> Result<ProductRecord, DbError> {
        let mut tx = self.pool.begin().await?;
        let record =
            create_product_with_policy_in_tx(&mut tx, product, policy, auto_merge_repos).await?;
        tx.commit().await?;
        Ok(record)
    }

    /// Inserts or updates a [`ProductPolicy`] and its normalized environment tier rows atomically,
    /// rejecting any narrowing that would invalidate existing child
    /// [`ProjectScope`](dispatch_core::ProjectScope) rows.
    pub async fn upsert_product_policy(&self, policy: &ProductPolicy) -> Result<(), DbError> {
        self.upsert_product_policy_with_auto_merge(policy, None)
            .await
    }

    /// Inserts or updates a [`ProductPolicy`], its normalized environment tier rows, and
    /// (optionally) `auto_merge_repositories` inside a single atomic transaction, rejecting any
    /// narrowing that would invalidate existing child
    /// [`ProjectScope`](dispatch_core::ProjectScope) rows.
    pub async fn upsert_product_policy_with_auto_merge(
        &self,
        policy: &ProductPolicy,
        auto_merge_repos: Option<&[String]>,
    ) -> Result<(), DbError> {
        let mut tx = self.pool.begin().await?;
        upsert_product_policy_with_auto_merge_in_tx(&mut tx, policy, auto_merge_repos).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn get_product_policy(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
    ) -> Result<Option<ProductPolicy>, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let policy = get_product_policy_in_tx(&mut tx, Some(org_id), product_id, false).await?;
        tx.commit().await?;
        Ok(policy)
    }

    pub async fn list_product_policies_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProductPolicy>, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let id_rows = sqlx::query(
            r#"
            SELECT product_id
            FROM product_policies
            WHERE org_id = $1
            ORDER BY product_id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(&mut *tx)
        .await?;

        let mut policies = Vec::with_capacity(id_rows.len());
        for row in id_rows {
            let product_id = ProductId::new(row.try_get::<String, _>("product_id")?)?;
            if let Some(policy) =
                get_product_policy_in_tx(&mut tx, Some(org_id), &product_id, false).await?
            {
                policies.push(policy);
            }
        }
        tx.commit().await?;
        Ok(policies)
    }
}

pub(crate) async fn create_product_with_policy_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    product: &Product,
    policy: &ProductPolicy,
    auto_merge_repos: &[String],
) -> Result<ProductRecord, DbError> {
    if product.org_id() != &policy.org_id {
        return Err(PolicyError::OrgMismatch {
            expected: product.org_id().clone(),
            actual: policy.org_id.clone(),
        }
        .into());
    }
    if product.id() != &policy.product_id {
        return Err(PolicyError::ProductMismatch {
            expected: product.id().clone(),
            actual: policy.product_id.clone(),
        }
        .into());
    }

    // Lock top-down: organizations -> products -> product_policies.
    let org_exists = sqlx::query("SELECT 1 FROM organizations WHERE id = $1 FOR SHARE")
        .bind(product.org_id().as_str())
        .fetch_optional(&mut **tx)
        .await?;
    if org_exists.is_none() {
        return Err(DbError::NotFound {
            entity: "organization",
            id: product.org_id().to_string(),
        });
    }

    let row = sqlx::query(
        r#"
        INSERT INTO products (id, org_id, name, slug, description, status)
        VALUES ($1, $2, $3, $4, $5, $6)
        RETURNING id, org_id, name, slug, description, status, created_at, updated_at
        "#,
    )
    .bind(product.id().as_str())
    .bind(product.org_id().as_str())
    .bind(product.name())
    .bind(product.slug())
    .bind(product.description())
    .bind(product.status().as_str())
    .fetch_one(&mut **tx)
    .await
    .map_err(map_write_error)?;

    let record = map_product_record_row(&row)?;
    upsert_product_policy_with_auto_merge_in_tx(tx, policy, Some(auto_merge_repos)).await?;
    Ok(record)
}

pub(crate) async fn upsert_product_policy_with_auto_merge_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    policy: &ProductPolicy,
    auto_merge_repos: Option<&[String]>,
) -> Result<(), DbError> {
    // Lock parent product row FOR SHARE first to preserve top-down lock ordering
    // (`organizations` -> `products` -> `product_policies` -> `project_scopes` -> `subtask_scopes`).
    lock_product_exists_for_share_in_tx(tx, &policy.org_id, &policy.product_id).await?;

    let repos = encode_repos(&policy.scope);
    let actions = encode_actions(&policy.scope);

    let res = sqlx::query(
        r#"
        INSERT INTO product_policies (
            product_id,
            org_id,
            allowed_repositories,
            allowed_actions,
            stall_timeout_secs,
            soft_checkpoint_secs,
            hard_ceiling_secs,
            max_active_secs,
            max_attempts,
            max_review_rounds
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        ON CONFLICT (product_id) DO UPDATE SET
            allowed_repositories = EXCLUDED.allowed_repositories,
            allowed_actions = EXCLUDED.allowed_actions,
            stall_timeout_secs = EXCLUDED.stall_timeout_secs,
            soft_checkpoint_secs = EXCLUDED.soft_checkpoint_secs,
            hard_ceiling_secs = EXCLUDED.hard_ceiling_secs,
            max_active_secs = EXCLUDED.max_active_secs,
            max_attempts = EXCLUDED.max_attempts,
            max_review_rounds = EXCLUDED.max_review_rounds,
            updated_at = NOW()
        WHERE product_policies.org_id = EXCLUDED.org_id
        "#,
    )
    .bind(policy.product_id.as_str())
    .bind(policy.org_id.as_str())
    .bind(&repos)
    .bind(&actions)
    .bind(policy.execution_guardrails.stall_timeout_secs())
    .bind(policy.execution_guardrails.soft_checkpoint_secs())
    .bind(policy.execution_guardrails.hard_ceiling_secs())
    .bind(policy.project_guardrails.max_active_secs())
    .bind(policy.project_guardrails.max_attempts())
    .bind(policy.project_guardrails.max_review_rounds())
    .execute(&mut **tx)
    .await
    .map_err(map_write_error)?;

    if res.rows_affected() == 0 {
        return Err(DbError::Conflict(format!(
            "product policy `{}` belongs to a different organization",
            policy.product_id
        )));
    }

    if let Some(auto_merge) = auto_merge_repos {
        sqlx::query(
            r#"
            UPDATE product_policies
            SET auto_merge_repositories = $3, updated_at = NOW()
            WHERE org_id = $1 AND product_id = $2
            "#,
        )
        .bind(policy.org_id.as_str())
        .bind(policy.product_id.as_str())
        .bind(auto_merge)
        .execute(&mut **tx)
        .await
        .map_err(map_write_error)?;
    }

    sqlx::query("DELETE FROM product_policy_environments WHERE product_id = $1")
        .bind(policy.product_id.as_str())
        .execute(&mut **tx)
        .await?;

    for env in policy.scope.environments() {
        sqlx::query(
            r#"
            INSERT INTO product_policy_environments (
                product_id,
                environment_name,
                environment_tier
            )
            VALUES ($1, $2, $3)
            "#,
        )
        .bind(policy.product_id.as_str())
        .bind(env.name())
        .bind(env.tier().as_str())
        .execute(&mut **tx)
        .await
        .map_err(map_write_error)?;
    }

    // Verify existing child project scopes still narrow the updated product policy (locking
    // children in deterministic order after the parent row is exclusively locked).
    let child_project_rows = sqlx::query(
        r#"
        SELECT project_id, allowed_repositories, allowed_actions
        FROM project_scopes
        WHERE org_id = $1 AND product_id = $2
        ORDER BY project_id ASC
        FOR SHARE
        "#,
    )
    .bind(policy.org_id.as_str())
    .bind(policy.product_id.as_str())
    .fetch_all(&mut **tx)
    .await?;

    for child_row in child_project_rows {
        let child_project_id: String = child_row.try_get("project_id")?;
        let env_rows = sqlx::query(
            r#"
            SELECT environment_name, environment_tier
            FROM project_scope_environments
            WHERE project_id = $1
            ORDER BY environment_name ASC
            "#,
        )
        .bind(&child_project_id)
        .fetch_all(&mut **tx)
        .await?;
        let child_scope = build_policy_scope(
            child_row.try_get::<Vec<String>, _>("allowed_repositories")?,
            &env_rows,
            child_row.try_get::<Vec<String>, _>("allowed_actions")?,
        )?;
        child_scope.validate_narrowing(&policy.scope)?;
    }

    Ok(())
}

pub(crate) async fn get_product_policy_with_auto_merge_for_update_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    product_id: &ProductId,
) -> Result<Option<(ProductPolicy, Vec<String>)>, DbError> {
    let row = sqlx::query(
        r#"
        SELECT
            product_id,
            org_id,
            allowed_repositories,
            allowed_actions,
            auto_merge_repositories,
            stall_timeout_secs,
            soft_checkpoint_secs,
            hard_ceiling_secs,
            max_active_secs,
            max_attempts,
            max_review_rounds
        FROM product_policies
        WHERE org_id = $1 AND product_id = $2
        FOR UPDATE
        "#,
    )
    .bind(org_id.as_str())
    .bind(product_id.as_str())
    .fetch_optional(&mut **tx)
    .await?;

    let Some(row) = row else {
        return Ok(None);
    };

    let env_rows = sqlx::query(
        r#"
        SELECT environment_name, environment_tier
        FROM product_policy_environments
        WHERE product_id = $1
        ORDER BY environment_name ASC
        "#,
    )
    .bind(product_id.as_str())
    .fetch_all(&mut **tx)
    .await?;

    let scope = build_policy_scope(
        row.try_get::<Vec<String>, _>("allowed_repositories")?,
        &env_rows,
        row.try_get::<Vec<String>, _>("allowed_actions")?,
    )?;
    let execution_guardrails = ExecutionGuardrails::new(
        row.try_get("stall_timeout_secs")?,
        row.try_get("soft_checkpoint_secs")?,
        row.try_get("hard_ceiling_secs")?,
    )?;
    let project_guardrails = ProjectGuardrails::new(
        row.try_get("max_active_secs")?,
        row.try_get("max_attempts")?,
        row.try_get("max_review_rounds")?,
    )?;
    let auto_merge_repos: Vec<String> = row.try_get("auto_merge_repositories")?;

    Ok(Some((
        ProductPolicy {
            org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
            product_id: ProductId::new(row.try_get::<String, _>("product_id")?)?,
            scope,
            execution_guardrails,
            project_guardrails,
        },
        auto_merge_repos,
    )))
}

pub(crate) async fn get_product_policy_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: Option<&OrgId>,
    product_id: &ProductId,
    for_share: bool,
) -> Result<Option<ProductPolicy>, DbError> {
    let row = match (org_id, for_share) {
        (Some(org_id), true) => {
            sqlx::query(
                r#"
                SELECT
                    product_id,
                    org_id,
                    allowed_repositories,
                    allowed_actions,
                    stall_timeout_secs,
                    soft_checkpoint_secs,
                    hard_ceiling_secs,
                    max_active_secs,
                    max_attempts,
                    max_review_rounds
                FROM product_policies
                WHERE org_id = $1 AND product_id = $2
                FOR SHARE
                "#,
            )
            .bind(org_id.as_str())
            .bind(product_id.as_str())
            .fetch_optional(&mut **tx)
            .await?
        }
        (Some(org_id), false) => {
            sqlx::query(
                r#"
                SELECT
                    product_id,
                    org_id,
                    allowed_repositories,
                    allowed_actions,
                    stall_timeout_secs,
                    soft_checkpoint_secs,
                    hard_ceiling_secs,
                    max_active_secs,
                    max_attempts,
                    max_review_rounds
                FROM product_policies
                WHERE org_id = $1 AND product_id = $2
                "#,
            )
            .bind(org_id.as_str())
            .bind(product_id.as_str())
            .fetch_optional(&mut **tx)
            .await?
        }
        (None, true) => {
            sqlx::query(
                r#"
                SELECT
                    product_id,
                    org_id,
                    allowed_repositories,
                    allowed_actions,
                    stall_timeout_secs,
                    soft_checkpoint_secs,
                    hard_ceiling_secs,
                    max_active_secs,
                    max_attempts,
                    max_review_rounds
                FROM product_policies
                WHERE product_id = $1
                FOR SHARE
                "#,
            )
            .bind(product_id.as_str())
            .fetch_optional(&mut **tx)
            .await?
        }
        (None, false) => {
            sqlx::query(
                r#"
                SELECT
                    product_id,
                    org_id,
                    allowed_repositories,
                    allowed_actions,
                    stall_timeout_secs,
                    soft_checkpoint_secs,
                    hard_ceiling_secs,
                    max_active_secs,
                    max_attempts,
                    max_review_rounds
                FROM product_policies
                WHERE product_id = $1
                "#,
            )
            .bind(product_id.as_str())
            .fetch_optional(&mut **tx)
            .await?
        }
    };

    let Some(row) = row else {
        return Ok(None);
    };

    let env_rows = sqlx::query(
        r#"
        SELECT environment_name, environment_tier
        FROM product_policy_environments
        WHERE product_id = $1
        ORDER BY environment_name ASC
        "#,
    )
    .bind(product_id.as_str())
    .fetch_all(&mut **tx)
    .await?;

    let scope = build_policy_scope(
        row.try_get::<Vec<String>, _>("allowed_repositories")?,
        &env_rows,
        row.try_get::<Vec<String>, _>("allowed_actions")?,
    )?;

    let execution_guardrails = ExecutionGuardrails::new(
        row.try_get("stall_timeout_secs")?,
        row.try_get("soft_checkpoint_secs")?,
        row.try_get("hard_ceiling_secs")?,
    )?;
    let project_guardrails = ProjectGuardrails::new(
        row.try_get("max_active_secs")?,
        row.try_get("max_attempts")?,
        row.try_get("max_review_rounds")?,
    )?;

    Ok(Some(ProductPolicy {
        org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
        product_id: ProductId::new(row.try_get::<String, _>("product_id")?)?,
        scope,
        execution_guardrails,
        project_guardrails,
    }))
}
