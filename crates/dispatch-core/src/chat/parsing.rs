//! String parsing (`FromStr`) implementations for interactive agent chat enums.

use std::str::FromStr;

use super::autonomy::ChatAutonomyMode;
use super::error::ChatError;
use super::message::{ChatMessageRole, ChatMessageStatus};
use super::session::{ChatScopeKind, ChatSessionStatus};
use super::turn::{ChatTurnEventKind, ChatTurnMode, ChatTurnStatus};

impl FromStr for ChatScopeKind {
    type Err = ChatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "workspace" => Ok(Self::Workspace),
            "product" => Ok(Self::Product),
            "project" => Ok(Self::Project),
            "ticket" => Ok(Self::Ticket),
            other => Err(ChatError::InvalidScopeKind(other.to_string())),
        }
    }
}

impl FromStr for ChatSessionStatus {
    type Err = ChatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "active" => Ok(Self::Active),
            "archived" => Ok(Self::Archived),
            other => Err(ChatError::InvalidSessionStatus(other.to_string())),
        }
    }
}

impl FromStr for ChatMessageRole {
    type Err = ChatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "owner" => Ok(Self::Owner),
            "agent" => Ok(Self::Agent),
            "system" => Ok(Self::System),
            other => Err(ChatError::InvalidMessageRole(other.to_string())),
        }
    }
}

impl FromStr for ChatMessageStatus {
    type Err = ChatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "completed" => Ok(Self::Completed),
            "unavailable" => Ok(Self::Unavailable),
            "error" => Ok(Self::Error),
            other => Err(ChatError::InvalidMessageStatus(other.to_string())),
        }
    }
}

impl FromStr for ChatAutonomyMode {
    type Err = ChatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "plan_read_only" => Ok(Self::PlanReadOnly),
            "approval_required" => Ok(Self::ApprovalRequired),
            "auto_edit" => Ok(Self::AutoEdit),
            "auto_approve" => Ok(Self::AutoApprove),
            "full_access" => Ok(Self::FullAccess),
            other => Err(ChatError::InvalidAutonomyMode(other.to_string())),
        }
    }
}

impl FromStr for ChatTurnMode {
    type Err = ChatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "send" => Ok(Self::Send),
            "steer" => Ok(Self::Steer),
            other => Err(ChatError::InvalidTurnMode(other.to_string())),
        }
    }
}

impl FromStr for ChatTurnStatus {
    type Err = ChatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "queued" => Ok(Self::Queued),
            "running" => Ok(Self::Running),
            "completed" => Ok(Self::Completed),
            "interrupted" => Ok(Self::Interrupted),
            "failed" => Ok(Self::Failed),
            "unavailable" => Ok(Self::Unavailable),
            other => Err(ChatError::InvalidTurnStatus(other.to_string())),
        }
    }
}

impl FromStr for ChatTurnEventKind {
    type Err = ChatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "turn_started" => Ok(Self::TurnStarted),
            "delta_text" => Ok(Self::DeltaText),
            "tool_call_started" => Ok(Self::ToolCallStarted),
            "tool_call_completed" => Ok(Self::ToolCallCompleted),
            "approval_requested" => Ok(Self::ApprovalRequested),
            "approval_resolved" => Ok(Self::ApprovalResolved),
            "checkpoint_created" => Ok(Self::CheckpointCreated),
            "context_usage_updated" => Ok(Self::ContextUsageUpdated),
            "context_compacted" => Ok(Self::ContextCompacted),
            "sub_agent_updated" => Ok(Self::SubAgentUpdated),
            "comms_room_opened" => Ok(Self::CommsRoomOpened),
            "comms_room_closed" => Ok(Self::CommsRoomClosed),
            "question_requested" => Ok(Self::QuestionRequested),
            "question_answered" => Ok(Self::QuestionAnswered),
            "turn_completed" => Ok(Self::TurnCompleted),
            "turn_interrupted" => Ok(Self::TurnInterrupted),
            "turn_failed" => Ok(Self::TurnFailed),
            other => Err(ChatError::InvalidTurnEventKind(other.to_string())),
        }
    }
}
