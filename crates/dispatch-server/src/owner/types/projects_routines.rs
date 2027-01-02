//! Project management, stop/resume controls, and recurring schedule routine DTOs.

use chrono::{DateTime, Utc};
use dispatch_core::{
    ActionType, AgentId, OrgId, ProductId, ProjectGuardrailStatus, ProjectGuardrails, ProjectId,
    ProjectUsage, StopScope, TargetEnvironment,
};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use super::common::OwnerProjectStatus;

/// Query filters for `GET /api/v1/projects`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct ProjectListQuery {
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    #[param(value_type = Option<String>)]
    pub product_id: Option<String>,
    pub status: Option<OwnerProjectStatus>,
}

/// Effective policy scope summary rendered on Projects and Products.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PolicyScopeSummary {
    pub allowed_repositories: Vec<String>,
    pub allowed_environments: Vec<TargetEnvironment>,
    pub allowed_actions: Vec<ActionType>,
    pub inherited_from_product: bool,
}

/// Project detail entry returned by `GET /api/v1/projects` and `POST /api/v1/projects`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerProjectDetail {
    pub id: ProjectId,
    pub org_id: OrgId,
    pub product_id: ProductId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_name: Option<String>,
    pub title: String,
    pub description: String,
    pub status: OwnerProjectStatus,
    pub scope: PolicyScopeSummary,
    pub usage: ProjectUsage,
    pub guardrails: ProjectGuardrails,
    pub guardrail_status: ProjectGuardrailStatus,
    pub total_tickets: u64,
    pub done_tickets: u64,
    pub blocked_tickets: u64,
    pub in_progress_tickets: u64,
    pub stopped: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub stop_reason: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Response returned by `GET /api/v1/projects`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ProjectListResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub projects: Vec<OwnerProjectDetail>,
}

/// Request body for `POST /api/v1/projects`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateProjectRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub product_id: ProductId,
    pub title: String,
    #[serde(default)]
    pub description: Option<String>,
    /// Optional repository subset narrowing the product's `allowed_repositories`.
    #[serde(default)]
    pub allowed_repositories: Option<Vec<String>>,
    /// Optional environment subset narrowing the product's `allowed_environments`.
    #[serde(default)]
    pub allowed_environments: Option<Vec<TargetEnvironment>>,
    /// Optional action subset narrowing the product's `allowed_actions`.
    #[serde(default)]
    pub allowed_actions: Option<Vec<ActionType>>,
    /// Optional guardrail ceiling (must not exceed the product's configured project guardrails).
    #[serde(default)]
    pub guardrails: Option<ProjectGuardrails>,
}

/// Request body for `POST /api/v1/projects/{project_id}/stop`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct StopProjectRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

/// Response returned by `POST /api/v1/projects/{project_id}/stop`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct StopProjectResponse {
    pub project_id: ProjectId,
    pub scope: StopScope,
    pub reason: String,
    pub affected_executions: u64,
    pub stopped_at: DateTime<Utc>,
}

/// Response returned by `DELETE /api/v1/projects/{project_id}/stop`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ResumeProjectResponse {
    pub project_id: ProjectId,
    pub resumed: bool,
    pub resumed_at: DateTime<Utc>,
}

/// Recurring schedule routine entry returned by `/api/v1/routines*`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerRoutineItem {
    pub id: String,
    pub org_id: OrgId,
    pub product_id: ProductId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub project_id: Option<ProjectId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub assigned_agent_id: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub assigned_agent_name: Option<String>,
    pub name: String,
    pub schedule_cron: String,
    pub prompt_template: String,
    pub enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub last_run_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub next_run_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Response returned by `GET /api/v1/routines`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RoutineListResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub routines: Vec<OwnerRoutineItem>,
}

/// Request body for `POST /api/v1/routines`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateRoutineRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub product_id: ProductId,
    #[serde(default)]
    pub project_id: Option<ProjectId>,
    #[serde(default)]
    pub assigned_agent_id: Option<AgentId>,
    pub name: String,
    pub schedule_cron: String,
    pub prompt_template: String,
    #[serde(default)]
    pub enabled: Option<bool>,
}

/// Request body for `PATCH /api/v1/routines/{routine_id}`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct UpdateRoutineRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub schedule_cron: Option<String>,
    #[serde(default)]
    pub prompt_template: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub project_id: Option<ProjectId>,
    #[serde(default)]
    pub clear_project_id: bool,
    #[serde(default)]
    pub assigned_agent_id: Option<AgentId>,
    #[serde(default)]
    pub clear_assigned_agent_id: bool,
}
