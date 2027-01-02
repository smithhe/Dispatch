//! Workspace AI assistant conversation request and response DTOs.

use dispatch_core::{DecisionCardId, OrgId, ProductId, ProjectId, TicketId};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Role of a prior conversation message supplied to `POST /api/v1/ai/chat`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AiChatRole {
    User,
    Assistant,
}

/// Single conversation history turn passed to `POST /api/v1/ai/chat`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkspaceAiHistoryTurn {
    pub role: AiChatRole,
    pub content: String,
}

/// Optional workspace context hint grounding `POST /api/v1/ai/chat` within the owner's `org_id`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct WorkspaceAiContextHint {
    #[serde(default)]
    pub route: Option<String>,
    #[serde(default)]
    pub ticket_id: Option<TicketId>,
    #[serde(default)]
    pub project_id: Option<ProjectId>,
    #[serde(default)]
    pub product_id: Option<ProductId>,
    #[serde(default)]
    pub decision_card_id: Option<DecisionCardId>,
}

/// Request body for `POST /api/v1/ai/chat`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct WorkspaceAiChatRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub message: String,
    #[serde(default)]
    pub context: Option<WorkspaceAiContextHint>,
    #[serde(default)]
    pub history: Vec<WorkspaceAiHistoryTurn>,
}

/// Honest outcome status returned by `POST /api/v1/ai/chat`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceAiChatStatus {
    Answered,
    Unconfigured,
    Unavailable,
}

/// Secret-free response returned by `POST /api/v1/ai/chat`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkspaceAiChatResponse {
    pub status: WorkspaceAiChatStatus,
    pub reply: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub model: Option<String>,
    pub grounded_entities: Vec<String>,
    pub redaction_applied: bool,
}
