//! First-class product, product policy, project scope, and subtask scope repository.
//!
//! Persists explicit `org_id` foreign keys and normalized `(environment_name, environment_tier)`
//! rows (`development`, `staging`, `production`), validates narrowing chains transactionally
//! under deterministic top-down row locks (`organizations` -> `products` -> `product_policies` ->
//! `project_scopes` -> `subtask_scopes`), and prevents parent updates from stranding existing child
//! scopes.

use std::collections::BTreeSet;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use dispatch_core::{
    ExecutionGuardrails, OrgId, PolicyError, PolicyScope, Product, ProductId, ProductPolicy,
    ProductStatus, ProjectGuardrails, ProjectId, ProjectScope, RepoIdentifier, SubtaskScope,
    TargetEnvironment, TicketId,
};
use sqlx::{PgPool, Row};

use super::{
    DbError, action_type_from_str, action_type_to_str, environment_tier_from_str, map_write_error,
};

/// Persisted first-class [`Product`] row paired with creation and update timestamps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProductRecord {
    pub product: Product,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct PolicyRepository {
    pool: PgPool,
}

impl PolicyRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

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

    /// Inserts or updates a first-class [`Product`] row under top-down locks
    /// (`organizations` -> `products`), rejecting cross-organization overwrites.
    pub async fn upsert_product(&self, product: &Product) -> Result<ProductRecord, DbError> {
        let mut tx = self.pool.begin().await?;
        let org_exists = sqlx::query("SELECT 1 FROM organizations WHERE id = $1 FOR SHARE")
            .bind(product.org_id().as_str())
            .fetch_optional(&mut *tx)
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
            ON CONFLICT (id) DO UPDATE SET
                name = EXCLUDED.name,
                slug = EXCLUDED.slug,
                description = EXCLUDED.description,
                status = EXCLUDED.status,
                updated_at = NOW()
            WHERE products.org_id = EXCLUDED.org_id
            RETURNING id, org_id, name, slug, description, status, created_at, updated_at
            "#,
        )
        .bind(product.id().as_str())
        .bind(product.org_id().as_str())
        .bind(product.name())
        .bind(product.slug())
        .bind(product.description())
        .bind(product.status().as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_write_error)?;

        let Some(row) = row else {
            return Err(DbError::Conflict(format!(
                "product `{}` belongs to a different organization",
                product.id()
            )));
        };

        let record = map_product_record_row(&row)?;
        tx.commit().await?;
        Ok(record)
    }

    pub async fn get_product(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
    ) -> Result<Option<ProductRecord>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT id, org_id, name, slug, description, status, created_at, updated_at
            FROM products
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(product_id.as_str())
        .fetch_optional(&self.pool)
        .await?;
        row.as_ref().map(map_product_record_row).transpose()
    }

    pub async fn list_products_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProductRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT id, org_id, name, slug, description, status, created_at, updated_at
            FROM products
            WHERE org_id = $1
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(map_product_record_row).collect()
    }

    /// Inserts or updates a [`ProductPolicy`] and its normalized environment tier rows atomically,
    /// rejecting any narrowing that would invalidate existing child [`ProjectScope`] rows.
    pub async fn upsert_product_policy(&self, policy: &ProductPolicy) -> Result<(), DbError> {
        self.upsert_product_policy_with_auto_merge(policy, None)
            .await
    }

    /// Inserts or updates a [`ProductPolicy`], its normalized environment tier rows, and
    /// (optionally) `auto_merge_repositories` inside a single atomic transaction, rejecting any
    /// narrowing that would invalidate existing child [`ProjectScope`] rows.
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

    /// Inserts or updates a [`ProjectScope`] after locking and verifying it narrows its authoritative
    /// [`ProductPolicy`] (`FOR SHARE`) and verifying existing direct top-level child
    /// [`SubtaskScope`] rows still narrow the updated project scope.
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

pub(crate) async fn lock_product_for_share_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    product_id: &ProductId,
) -> Result<Option<ProductRecord>, DbError> {
    let row = sqlx::query(
        r#"
        SELECT id, org_id, name, slug, description, status, created_at, updated_at
        FROM products
        WHERE org_id = $1 AND id = $2
        FOR SHARE
        "#,
    )
    .bind(org_id.as_str())
    .bind(product_id.as_str())
    .fetch_optional(&mut **tx)
    .await?;
    row.as_ref().map(map_product_record_row).transpose()
}

pub(crate) async fn lock_product_for_update_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    product_id: &ProductId,
) -> Result<Option<ProductRecord>, DbError> {
    let row = sqlx::query(
        r#"
        SELECT id, org_id, name, slug, description, status, created_at, updated_at
        FROM products
        WHERE org_id = $1 AND id = $2
        FOR UPDATE
        "#,
    )
    .bind(org_id.as_str())
    .bind(product_id.as_str())
    .fetch_optional(&mut **tx)
    .await?;
    row.as_ref().map(map_product_record_row).transpose()
}

pub(crate) async fn update_product_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    product: &Product,
) -> Result<ProductRecord, DbError> {
    let row = sqlx::query(
        r#"
        UPDATE products
        SET name = $3,
            description = $4,
            status = $5,
            updated_at = NOW()
        WHERE org_id = $1 AND id = $2
        RETURNING id, org_id, name, slug, description, status, created_at, updated_at
        "#,
    )
    .bind(product.org_id().as_str())
    .bind(product.id().as_str())
    .bind(product.name())
    .bind(product.description())
    .bind(product.status().as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(map_write_error)?;

    let Some(row) = row else {
        return Err(DbError::NotFound {
            entity: "product",
            id: product.id().to_string(),
        });
    };
    map_product_record_row(&row)
}

async fn lock_product_exists_for_share_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    product_id: &ProductId,
) -> Result<(), DbError> {
    let row = sqlx::query("SELECT org_id FROM products WHERE id = $1 FOR SHARE")
        .bind(product_id.as_str())
        .fetch_optional(&mut **tx)
        .await?;
    let Some(row) = row else {
        return Err(DbError::NotFound {
            entity: "product",
            id: product_id.to_string(),
        });
    };
    let persisted_org: String = row.try_get("org_id")?;
    if persisted_org != org_id.as_str() {
        return Err(DbError::Conflict(format!(
            "product `{product_id}` belongs to a different organization"
        )));
    }
    Ok(())
}

fn map_product_record_row(row: &sqlx::postgres::PgRow) -> Result<ProductRecord, DbError> {
    let id = ProductId::new(row.try_get::<String, _>("id")?)?;
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let name: String = row.try_get("name")?;
    let slug: String = row.try_get("slug")?;
    let description: String = row.try_get("description")?;
    let status_raw: String = row.try_get("status")?;
    let status = ProductStatus::from_str(&status_raw)?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at")?;
    let product = Product::new(id, org_id, name, slug, description, status)?;
    Ok(ProductRecord {
        product,
        created_at,
        updated_at,
    })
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

async fn get_project_scope_with_product_in_tx(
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

async fn get_project_scope_in_tx(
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

fn encode_repos(scope: &PolicyScope) -> Vec<String> {
    scope
        .repositories()
        .iter()
        .map(|r| r.as_str().to_string())
        .collect()
}

fn encode_actions(scope: &PolicyScope) -> Vec<String> {
    scope
        .actions()
        .iter()
        .map(|a| action_type_to_str(*a).to_string())
        .collect()
}

fn build_policy_scope(
    repo_strings: Vec<String>,
    env_rows: &[sqlx::postgres::PgRow],
    action_strings: Vec<String>,
) -> Result<PolicyScope, DbError> {
    let mut repos = Vec::with_capacity(repo_strings.len());
    for raw in repo_strings {
        repos.push(RepoIdentifier::parse(raw)?);
    }

    let mut envs = Vec::with_capacity(env_rows.len());
    for row in env_rows {
        let name: String = row.try_get("environment_name")?;
        let tier = environment_tier_from_str(&row.try_get::<String, _>("environment_tier")?)?;
        envs.push(TargetEnvironment::new(name, tier)?);
    }

    let mut actions = Vec::with_capacity(action_strings.len());
    for raw in action_strings {
        actions.push(action_type_from_str(&raw)?);
    }

    Ok(PolicyScope::new(repos, envs, actions)?)
}
