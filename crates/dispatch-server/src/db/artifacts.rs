//! Object-store artifact metadata reference repository.

use chrono::{DateTime, Utc};
use dispatch_core::{ExecutionId, OrgId, ProductId, ProjectId, Sha256Digest, TicketId};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{PgPool, Row};

use super::{DbError, map_write_error};

/// Persisted metadata pointer to an artifact stored in the configured `object_store` backend.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactReference {
    pub id: String,
    pub org_id: OrgId,
    pub product_id: Option<ProductId>,
    pub project_id: Option<ProjectId>,
    pub ticket_id: Option<TicketId>,
    pub execution_id: Option<ExecutionId>,
    pub kind: String,
    pub object_key: String,
    pub content_type: String,
    pub size_bytes: i64,
    pub sha256: Sha256Digest,
    pub metadata: Value,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct ArtifactRepository {
    pool: PgPool,
}

impl ArtifactRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn create(&self, artifact: &ArtifactReference) -> Result<(), DbError> {
        sqlx::query(
            r#"
            INSERT INTO artifact_references (
                id,
                org_id,
                product_id,
                project_id,
                ticket_id,
                execution_id,
                kind,
                object_key,
                content_type,
                size_bytes,
                sha256,
                metadata,
                created_at,
                expires_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
            "#,
        )
        .bind(&artifact.id)
        .bind(artifact.org_id.as_str())
        .bind(artifact.product_id.as_ref().map(ProductId::as_str))
        .bind(artifact.project_id.as_ref().map(ProjectId::as_str))
        .bind(artifact.ticket_id.as_ref().map(TicketId::as_str))
        .bind(artifact.execution_id.as_ref().map(ExecutionId::as_str))
        .bind(&artifact.kind)
        .bind(&artifact.object_key)
        .bind(&artifact.content_type)
        .bind(artifact.size_bytes)
        .bind(artifact.sha256.as_str())
        .bind(sqlx::types::Json(&artifact.metadata))
        .bind(artifact.created_at)
        .bind(artifact.expires_at)
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(())
    }

    pub async fn get_by_id(
        &self,
        org_id: &OrgId,
        id: &str,
    ) -> Result<Option<ArtifactReference>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, execution_id,
                kind, object_key, content_type, size_bytes, sha256, metadata,
                created_at, expires_at
            FROM artifact_references
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_artifact_row).transpose()
    }

    pub async fn get_by_object_key(
        &self,
        org_id: &OrgId,
        object_key: &str,
    ) -> Result<Option<ArtifactReference>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, execution_id,
                kind, object_key, content_type, size_bytes, sha256, metadata,
                created_at, expires_at
            FROM artifact_references
            WHERE org_id = $1 AND object_key = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(object_key)
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_artifact_row).transpose()
    }

    pub async fn list_for_execution(
        &self,
        org_id: &OrgId,
        execution_id: &ExecutionId,
    ) -> Result<Vec<ArtifactReference>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, execution_id,
                kind, object_key, content_type, size_bytes, sha256, metadata,
                created_at, expires_at
            FROM artifact_references
            WHERE org_id = $1 AND execution_id = $2
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(execution_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_artifact_row).collect()
    }

    pub async fn list_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ArtifactReference>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, execution_id,
                kind, object_key, content_type, size_bytes, sha256, metadata,
                created_at, expires_at
            FROM artifact_references
            WHERE org_id = $1 AND ticket_id = $2
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_artifact_row).collect()
    }

    pub async fn purge_expired(&self, now: DateTime<Utc>) -> Result<u64, DbError> {
        let res = sqlx::query(
            r#"
            DELETE FROM artifact_references
            WHERE expires_at IS NOT NULL AND expires_at <= $1
            "#,
        )
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }
}

fn map_artifact_row(row: &sqlx::postgres::PgRow) -> Result<ArtifactReference, DbError> {
    let metadata: sqlx::types::Json<Value> = row.try_get("metadata")?;
    Ok(ArtifactReference {
        id: row.try_get("id")?,
        org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
        product_id: row
            .try_get::<Option<String>, _>("product_id")?
            .map(ProductId::new)
            .transpose()?,
        project_id: row
            .try_get::<Option<String>, _>("project_id")?
            .map(ProjectId::new)
            .transpose()?,
        ticket_id: row
            .try_get::<Option<String>, _>("ticket_id")?
            .map(TicketId::new)
            .transpose()?,
        execution_id: row
            .try_get::<Option<String>, _>("execution_id")?
            .map(ExecutionId::new)
            .transpose()?,
        kind: row.try_get("kind")?,
        object_key: row.try_get("object_key")?,
        content_type: row.try_get("content_type")?,
        size_bytes: row.try_get("size_bytes")?,
        sha256: Sha256Digest::parse(row.try_get::<String, _>("sha256")?)?,
        metadata: metadata.0,
        created_at: row.try_get("created_at")?,
        expires_at: row.try_get("expires_at")?,
    })
}
