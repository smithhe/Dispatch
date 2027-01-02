//! Product management, safety policy, organization settings, and Linear mapping DTOs.

use chrono::{DateTime, Utc};
use dispatch_core::{
    ActionType, ExecutionGuardrails, ObjectStoreBackend, OrgId, ProductId, ProductStatus,
    ProjectGuardrails, TargetEnvironment, TeamId, TicketStage,
};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// First-class Product summary with identity, work rollups, and attached safety policy returned
/// by `GET /api/v1/products`, `POST /api/v1/products`, `PATCH /api/v1/products/{product_id}`, and
/// `PATCH /api/v1/products/{product_id}/policy`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerProductDetail {
    pub product_id: ProductId,
    pub org_id: OrgId,
    pub name: String,
    pub slug: String,
    pub description: String,
    pub status: ProductStatus,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub allowed_repositories: Vec<String>,
    /// Subset of `allowed_repositories` with explicit opt-in auto-merge enabled.
    pub auto_merge_repositories: Vec<String>,
    pub allowed_environments: Vec<TargetEnvironment>,
    pub allowed_actions: Vec<ActionType>,
    pub execution_guardrails: ExecutionGuardrails,
    pub project_guardrails: ProjectGuardrails,
    pub project_count: u64,
    pub active_project_count: u64,
    pub ticket_count: u64,
    pub in_progress_tickets: u64,
    pub blocked_tickets: u64,
    pub done_tickets: u64,
    pub routine_count: u64,
}

/// Response returned by `GET /api/v1/products`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ProductListResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub products: Vec<OwnerProductDetail>,
}

/// Request body for `POST /api/v1/products`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateProductRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub name: String,
    /// Optional editable lowercase slug; auto-derived from `name` when omitted.
    #[serde(default)]
    pub slug: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    /// Optional initial lifecycle status (defaults to `active`).
    #[serde(default)]
    pub status: Option<ProductStatus>,
    /// Optional initial allowed repositories (defaults to empty).
    #[serde(default)]
    pub allowed_repositories: Option<Vec<String>>,
    /// Optional per-repository auto-merge opt-in list (must be a subset of `allowed_repositories`).
    #[serde(default)]
    pub auto_merge_repositories: Option<Vec<String>>,
    /// Optional initial allowed target environments (defaults to empty).
    #[serde(default)]
    pub allowed_environments: Option<Vec<TargetEnvironment>>,
    /// Optional initial allowed actions (defaults to empty).
    #[serde(default)]
    pub allowed_actions: Option<Vec<ActionType>>,
    /// Optional execution guardrail ceilings (defaults to server defaults).
    #[serde(default)]
    pub execution_guardrails: Option<ExecutionGuardrails>,
    /// Optional project guardrail ceilings (defaults to server defaults).
    #[serde(default)]
    pub project_guardrails: Option<ProjectGuardrails>,
}

/// Request body for `PATCH /api/v1/products/{product_id}` updating Product identity and status.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateProductRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub status: Option<ProductStatus>,
}

/// Request body for `PATCH /api/v1/products/{product_id}/policy`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateProductPolicyRequest {
    #[serde(default)]
    pub allowed_repositories: Option<Vec<String>>,
    /// Generic per-repository auto-merge opt-in list (must be a subset of `allowed_repositories`).
    #[serde(default)]
    pub auto_merge_repositories: Option<Vec<String>>,
    #[serde(default)]
    pub allowed_environments: Option<Vec<TargetEnvironment>>,
    #[serde(default)]
    pub allowed_actions: Option<Vec<ActionType>>,
    #[serde(default)]
    pub execution_guardrails: Option<ExecutionGuardrails>,
    #[serde(default)]
    pub project_guardrails: Option<ProjectGuardrails>,
}

/// Secret-free OIDC authentication status summary returned by `GET /api/v1/settings`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OidcSettingsSummary {
    pub configured: bool,
    pub issuer_configured: bool,
    pub desktop_redirect_configured: bool,
    pub allowed_web_origins: Vec<String>,
}

/// Default execution & project guardrails plus artifact retention summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct GuardrailDefaultsSummary {
    pub execution_guardrails: ExecutionGuardrails,
    pub project_guardrails: ProjectGuardrails,
    pub object_store_backend: ObjectStoreBackend,
    pub log_retention_days: u32,
}

/// Secret-free status summary for the central human-facing writing pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WritingPipelineStatusSummary {
    pub enabled: bool,
    pub configured: bool,
    pub stages: Vec<String>,
    pub fallback_tag: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub degraded_reason: Option<String>,
}

/// Single canonical-stage to Linear workflow-state mapping entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LinearStageMappingEntry {
    pub stage: TicketStage,
    pub linear_state_id: String,
    pub linear_state_name: String,
    pub linear_state_type: String,
}

/// Per-Linear-team 6-stage status mapping bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TeamLinearMappingsItem {
    pub team_id: TeamId,
    pub team_name: String,
    pub team_key: String,
    pub mappings: Vec<LinearStageMappingEntry>,
}

/// Response returned by `GET /api/v1/settings`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerSettingsResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_name: Option<String>,
    pub oidc: OidcSettingsSummary,
    pub guardrail_defaults: GuardrailDefaultsSummary,
    pub writing_pipeline: WritingPipelineStatusSummary,
    pub linear_team_mappings: Vec<TeamLinearMappingsItem>,
}

/// Request body for `PATCH /api/v1/settings/linear-mappings/{team_id}`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct UpdateLinearMappingsRequest {
    pub mappings: Vec<LinearStageMappingEntry>,
}
