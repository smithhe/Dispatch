//! Workspace search and persisted board saved-view DTOs.

use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentId, OrgId, ProductId, ProductStatus, ProjectId, RuntimeKind, TicketId, TicketKind,
    TicketStage,
};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use crate::db::{BoardLayoutMode, SavedViewFilters};

use super::common::{OwnerAgentStatus, OwnerProjectStatus};

/// Query parameters for `GET /api/v1/search`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct WorkspaceSearchQuery {
    /// Optional organization identifier. Defaults to the primary organization when omitted.
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    /// Non-empty search text matched across tickets, projects, products, and agents.
    pub q: Option<String>,
    /// Optional maximum number of matches returned per entity category (1..=50, default 20).
    #[param(minimum = 1, maximum = 50)]
    pub limit: Option<usize>,
}

/// Ticket match returned by `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SearchTicketHit {
    pub id: TicketId,
    pub product_id: ProductId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_name: Option<String>,
    pub project_id: ProjectId,
    pub title: String,
    pub stage: TicketStage,
    pub kind: TicketKind,
}

/// Project match returned by `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SearchProjectHit {
    pub id: ProjectId,
    pub product_id: ProductId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_name: Option<String>,
    pub title: String,
    pub status: OwnerProjectStatus,
}

/// Product match returned by `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SearchProductHit {
    pub product_id: ProductId,
    pub name: String,
    pub slug: String,
    pub status: ProductStatus,
    pub allowed_repositories: Vec<String>,
}

/// Agent match returned by `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SearchAgentHit {
    pub id: AgentId,
    pub name: String,
    pub role: String,
    pub runtime: RuntimeKind,
    pub status: OwnerAgentStatus,
}

/// Response returned by `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkspaceSearchResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub query: String,
    pub tickets: Vec<SearchTicketHit>,
    pub projects: Vec<SearchProjectHit>,
    pub products: Vec<SearchProductHit>,
    pub agents: Vec<SearchAgentHit>,
}

/// Persisted board saved view exposed via `/api/v1/saved-views`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SavedViewItem {
    pub id: String,
    pub org_id: OrgId,
    pub name: String,
    pub layout: BoardLayoutMode,
    pub filters: SavedViewFilters,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Response returned by `GET /api/v1/saved-views`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SavedViewListResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub views: Vec<SavedViewItem>,
}

/// Request body for `POST /api/v1/saved-views`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateSavedViewRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub name: String,
    #[serde(default)]
    pub layout: BoardLayoutMode,
    #[serde(default)]
    pub filters: SavedViewFilters,
}

/// Response returned by `DELETE /api/v1/saved-views/{view_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DeleteSavedViewResponse {
    pub view_id: String,
    pub deleted: bool,
}
