//! First-class product record queries, updates, and top-down row locks.

use std::str::FromStr;

use chrono::{DateTime, Utc};
use dispatch_core::{OrgId, Product, ProductId, ProductStatus};
use sqlx::Row;

use crate::db::{DbError, map_write_error};

use super::repository::PolicyRepository;

/// Persisted first-class [`Product`] row paired with creation and update timestamps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProductRecord {
    pub product: Product,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl PolicyRepository {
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

pub(super) async fn lock_product_exists_for_share_in_tx(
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

pub(super) fn map_product_record_row(
    row: &sqlx::postgres::PgRow,
) -> Result<ProductRecord, DbError> {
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
