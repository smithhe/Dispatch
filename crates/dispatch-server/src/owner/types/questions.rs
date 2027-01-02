//! Inline agent question (`ask_question`) prompt, option, answer, and worker DTOs.

use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, ChatSessionId, DecisionCardId, OrgId};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

fn default_allow_custom_true() -> bool {
    true
}

/// Selectable choice presented inside an inline [`AgentQuestionPrompt`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentQuestionOption {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub description: Option<String>,
    #[serde(default)]
    pub recommended: bool,
}

/// Single structured prompt inside an inline [`AgentQuestionItem`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentQuestionPrompt {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub header: Option<String>,
    pub prompt: String,
    #[serde(default)]
    pub multi_select: bool,
    #[serde(default = "default_allow_custom_true")]
    pub allow_custom: bool,
    #[serde(default)]
    pub options: Vec<AgentQuestionOption>,
}

/// Owner answer corresponding to a single [`AgentQuestionPrompt`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentQuestionAnswer {
    pub question_id: String,
    #[serde(default)]
    pub selected_option_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub custom_text: Option<String>,
}

/// Lifecycle state of an inline [`AgentQuestionItem`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentQuestionStatus {
    Pending,
    Answered,
    Dismissed,
}

impl AgentQuestionStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Answered => "answered",
            Self::Dismissed => "dismissed",
        }
    }
}

impl std::fmt::Display for AgentQuestionStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for AgentQuestionStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "pending" => Ok(Self::Pending),
            "answered" => Ok(Self::Answered),
            "dismissed" => Ok(Self::Dismissed),
            other => Err(format!("invalid agent question status: {other}")),
        }
    }
}

/// Origin surface of an inline [`AgentQuestionItem`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentQuestionSourceKind {
    Chat,
    Comms,
}

impl AgentQuestionSourceKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Chat => "chat",
            Self::Comms => "comms",
        }
    }
}

impl std::fmt::Display for AgentQuestionSourceKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for AgentQuestionSourceKind {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "chat" => Ok(Self::Chat),
            "comms" => Ok(Self::Comms),
            other => Err(format!("invalid agent question source kind: {other}")),
        }
    }
}

/// Persisted inline agent question surfaced in `/chat`, `/comms`, and `/inbox` triage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentQuestionItem {
    pub id: String,
    pub org_id: OrgId,
    pub source_kind: AgentQuestionSourceKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub chat_session_id: Option<ChatSessionId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub comms_room_id: Option<dispatch_core::RoomId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub comms_room_title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub turn_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub escalation_card_id: Option<DecisionCardId>,
    pub asked_by_agent_id: AgentId,
    pub asked_by_agent_name: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub context: Option<String>,
    pub questions: Vec<AgentQuestionPrompt>,
    pub status: AgentQuestionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub answers: Option<Vec<AgentQuestionAnswer>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub answer_note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub answered_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Option input supplied by a worker calling `POST /api/v1/worker/questions`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerAgentQuestionOptionInput {
    #[serde(default)]
    pub id: Option<String>,
    pub label: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub recommended: bool,
}

/// Prompt input supplied by a worker calling `POST /api/v1/worker/questions`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerAgentQuestionPromptInput {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub header: Option<String>,
    pub prompt: String,
    #[serde(default)]
    pub multi_select: bool,
    #[serde(default = "default_allow_custom_true")]
    pub allow_custom: bool,
    #[serde(default)]
    pub options: Vec<WorkerAgentQuestionOptionInput>,
}

/// Request payload for `POST /api/v1/worker/questions`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerCreateAgentQuestionRequest {
    pub title: String,
    #[serde(default)]
    pub context: Option<String>,
    pub questions: Vec<WorkerAgentQuestionPromptInput>,
    #[serde(default)]
    pub room_id: Option<dispatch_core::RoomId>,
    #[serde(default)]
    pub chat_session_id: Option<ChatSessionId>,
}

/// Immediate non-blocking yield response returned by `POST /api/v1/worker/questions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerCreateAgentQuestionResponse {
    pub question_id: String,
    pub status: String,
    pub source_kind: AgentQuestionSourceKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub chat_session_id: Option<ChatSessionId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub comms_room_id: Option<dispatch_core::RoomId>,
    pub instruction: String,
}

/// Request payload for `POST /api/v1/questions/{question_id}/answer`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct AnswerAgentQuestionRequest {
    pub answers: Vec<AgentQuestionAnswer>,
    #[serde(default)]
    pub note: Option<String>,
}
