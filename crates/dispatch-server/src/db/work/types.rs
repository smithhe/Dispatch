//! Domain record types and [`WorkRepository`] handle for work persistence.

use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentId, ExecutionRecord, OrgId, ProductId, ProjectId, ProjectUsage, StopControl, TicketId,
    TicketWorkflow,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

use crate::db::DbError;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectStatus {
    #[default]
    Active,
    Paused,
    Completed,
    Cancelled,
}

impl ProjectStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, DbError> {
        match raw {
            "active" => Ok(Self::Active),
            "paused" => Ok(Self::Paused),
            "completed" => Ok(Self::Completed),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(DbError::InvalidData(format!(
                "unknown project status `{other}`"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectRecord {
    pub id: ProjectId,
    pub org_id: OrgId,
    pub product_id: ProductId,
    pub title: String,
    pub description: String,
    pub status: ProjectStatus,
    pub usage: ProjectUsage,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutineRecord {
    pub id: String,
    pub org_id: OrgId,
    pub product_id: ProductId,
    pub project_id: Option<ProjectId>,
    pub assigned_agent_id: Option<AgentId>,
    pub name: String,
    pub schedule_cron: String,
    pub prompt_template: String,
    pub enabled: bool,
    pub last_run_at: Option<DateTime<Utc>>,
    pub next_run_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicketRecord {
    pub id: TicketId,
    pub org_id: OrgId,
    pub product_id: ProductId,
    pub project_id: ProjectId,
    pub parent_ticket_id: Option<TicketId>,
    pub assigned_agent_id: Option<AgentId>,
    pub linear_issue_id: Option<String>,
    pub title: String,
    pub description: String,
    pub workflow: TicketWorkflow,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersistedStopControls {
    pub projects: Vec<(ProjectId, StopControl)>,
    pub tickets: Vec<(TicketId, StopControl)>,
}

/// Persisted execution run paired with its durable timestamps for workspace views.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionRunRecord {
    pub record: ExecutionRecord,
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct WorkRepository {
    pub(super) pool: PgPool,
}

impl WorkRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub(crate) fn pool(&self) -> &PgPool {
        &self.pool
    }
}
