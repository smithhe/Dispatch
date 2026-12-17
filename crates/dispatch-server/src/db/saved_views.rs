//! Persisted owner board saved views repository (`saved_views` table).

use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, OrgId, ProductId, ProjectId, TicketKind, TicketStage};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use utoipa::ToSchema;

use super::{DbError, map_write_error};

/// Board display layout stored with a saved view.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BoardLayoutMode {
    #[default]
    Board,
    List,
}

impl BoardLayoutMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Board => "board",
            Self::List => "list",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, DbError> {
        match raw {
            "board" => Ok(Self::Board),
            "list" => Ok(Self::List),
            other => Err(DbError::InvalidData(format!(
                "unknown board layout mode `{other}`"
            ))),
        }
    }
}

/// Filter criteria persisted as part of a saved board view.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SavedViewFilters {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_id: Option<ProductId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub project_id: Option<ProjectId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub stage: Option<TicketStage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub kind: Option<TicketKind>,
    #[serde(default)]
    pub blocked_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub include_completed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub q: Option<String>,
}

/// Persisted saved view record bound to an organization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SavedViewRecord {
    pub id: String,
    pub org_id: OrgId,
    pub name: String,
    pub layout: BoardLayoutMode,
    pub filters: SavedViewFilters,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct SavedViewRepository {
    pool: PgPool,
}

impl SavedViewRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn create_saved_view(&self, view: &SavedViewRecord) -> Result<(), DbError> {
        let filters_json = serde_json::to_value(&view.filters)?;
        sqlx::query(
            r#"
            INSERT INTO saved_views (
                id,
                org_id,
                name,
                layout,
                filters,
                created_at,
                updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            "#,
        )
        .bind(&view.id)
        .bind(view.org_id.as_str())
        .bind(&view.name)
        .bind(view.layout.as_str())
        .bind(sqlx::types::Json(filters_json))
        .bind(view.created_at)
        .bind(view.updated_at)
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(())
    }

    pub async fn list_saved_views_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<SavedViewRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT id, org_id, name, layout, filters, created_at, updated_at
            FROM saved_views
            WHERE org_id = $1
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_saved_view_row).collect()
    }

    pub async fn delete_saved_view(&self, org_id: &OrgId, view_id: &str) -> Result<bool, DbError> {
        let res = sqlx::query(
            r#"
            DELETE FROM saved_views
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(view_id)
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(res.rows_affected() > 0)
    }
}

fn map_saved_view_row(row: &sqlx::postgres::PgRow) -> Result<SavedViewRecord, DbError> {
    let filters_raw: sqlx::types::Json<serde_json::Value> = row.try_get("filters")?;
    let filters: SavedViewFilters = serde_json::from_value(filters_raw.0)?;
    Ok(SavedViewRecord {
        id: row.try_get("id")?,
        org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
        name: row.try_get("name")?,
        layout: BoardLayoutMode::parse(&row.try_get::<String, _>("layout")?)?,
        filters,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}
