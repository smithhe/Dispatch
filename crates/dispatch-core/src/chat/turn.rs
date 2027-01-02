//! Durable chat turn modes, execution lifecycle statuses, and normalized event kinds.

use std::fmt;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Submission mode for a durable interactive chat turn.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ChatTurnMode {
    #[default]
    Send,
    Steer,
}

impl ChatTurnMode {
    pub const ALL: [Self; 2] = [Self::Send, Self::Steer];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Send => "send",
            Self::Steer => "steer",
        }
    }
}

impl fmt::Display for ChatTurnMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Durable execution lifecycle status of a chat turn in `agent_chat_turns`.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ChatTurnStatus {
    #[default]
    Queued,
    Running,
    Completed,
    Interrupted,
    Failed,
    Unavailable,
}

impl ChatTurnStatus {
    pub const ALL: [Self; 6] = [
        Self::Queued,
        Self::Running,
        Self::Completed,
        Self::Interrupted,
        Self::Failed,
        Self::Unavailable,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Interrupted => "interrupted",
            Self::Failed => "failed",
            Self::Unavailable => "unavailable",
        }
    }

    pub const fn is_active(self) -> bool {
        matches!(self, Self::Queued | Self::Running)
    }

    pub const fn is_terminal(self) -> bool {
        !self.is_active()
    }
}

impl fmt::Display for ChatTurnStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Normalized event kinds emitted by live chat harness providers and persisted in
/// `agent_chat_events`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ChatTurnEventKind {
    TurnStarted,
    DeltaText,
    ToolCallStarted,
    ToolCallCompleted,
    ApprovalRequested,
    ApprovalResolved,
    CheckpointCreated,
    ContextUsageUpdated,
    ContextCompacted,
    SubAgentUpdated,
    CommsRoomOpened,
    CommsRoomClosed,
    QuestionRequested,
    QuestionAnswered,
    TurnCompleted,
    TurnInterrupted,
    TurnFailed,
}

impl ChatTurnEventKind {
    pub const ALL: [Self; 17] = [
        Self::TurnStarted,
        Self::DeltaText,
        Self::ToolCallStarted,
        Self::ToolCallCompleted,
        Self::ApprovalRequested,
        Self::ApprovalResolved,
        Self::CheckpointCreated,
        Self::ContextUsageUpdated,
        Self::ContextCompacted,
        Self::SubAgentUpdated,
        Self::CommsRoomOpened,
        Self::CommsRoomClosed,
        Self::QuestionRequested,
        Self::QuestionAnswered,
        Self::TurnCompleted,
        Self::TurnInterrupted,
        Self::TurnFailed,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TurnStarted => "turn_started",
            Self::DeltaText => "delta_text",
            Self::ToolCallStarted => "tool_call_started",
            Self::ToolCallCompleted => "tool_call_completed",
            Self::ApprovalRequested => "approval_requested",
            Self::ApprovalResolved => "approval_resolved",
            Self::CheckpointCreated => "checkpoint_created",
            Self::ContextUsageUpdated => "context_usage_updated",
            Self::ContextCompacted => "context_compacted",
            Self::SubAgentUpdated => "sub_agent_updated",
            Self::CommsRoomOpened => "comms_room_opened",
            Self::CommsRoomClosed => "comms_room_closed",
            Self::QuestionRequested => "question_requested",
            Self::QuestionAnswered => "question_answered",
            Self::TurnCompleted => "turn_completed",
            Self::TurnInterrupted => "turn_interrupted",
            Self::TurnFailed => "turn_failed",
        }
    }
}

impl fmt::Display for ChatTurnEventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
