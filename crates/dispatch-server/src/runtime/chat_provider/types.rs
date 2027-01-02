//! Shared request, response, streaming event, approval bridge, and error types for chat providers.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{
    ActionType, AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnEventKind, ChatTurnId,
    DecisionCardId, OrgId, RoomId, RuntimeKind,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use tokio::sync::oneshot;
use utoipa::ToSchema;

use super::super::types::McpBridgeConfig;

/// Capability flags honestly declared by a [`HarnessProvider`] instance.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct HarnessCapabilities {
    pub supports_streaming: bool,
    pub supports_session_resume: bool,
    pub supports_mcp: bool,
    pub supports_steer: bool,
    pub supports_interrupt: bool,
    pub supports_worktree_edits: bool,
    #[serde(default)]
    pub supports_native_compact: bool,
}

/// Public secret-free descriptor returned by `GET /api/v1/chat/providers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct HarnessProviderDescriptor {
    pub runtime_kind: RuntimeKind,
    pub provider_id: String,
    pub display_name: String,
    pub configured: bool,
    pub models: Vec<String>,
    pub capabilities: HarnessCapabilities,
}

/// Normalized streaming event emitted by any [`HarnessProvider`] during turn execution and
/// persisted into `agent_chat_events`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub enum ChatTurnEvent {
    TurnStarted {
        runtime_kind: RuntimeKind,
        #[serde(skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        resumed_session: bool,
    },
    DeltaText {
        delta: String,
    },
    ToolCallStarted {
        call_id: String,
        tool_name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
    },
    ToolCallCompleted {
        call_id: String,
        tool_name: String,
        succeeded: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
    },
    ApprovalRequested {
        #[serde(skip_serializing_if = "Option::is_none")]
        decision_card_id: Option<DecisionCardId>,
        action: ActionType,
        summary: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        repository: Option<String>,
    },
    ApprovalResolved {
        #[serde(skip_serializing_if = "Option::is_none")]
        decision_card_id: Option<DecisionCardId>,
        approved: bool,
        resolution: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    CheckpointCreated {
        checkpoint_ref: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        commit_sha: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
    },
    ContextUsageUpdated {
        used_tokens: u64,
        max_tokens: u64,
    },
    ContextCompacted {
        used_tokens: u64,
        max_tokens: u64,
        compacted_at: chrono::DateTime<chrono::Utc>,
        #[serde(skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        compacted_through_message_seq: Option<i64>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        preserve_runtime_handle: bool,
    },
    SubAgentUpdated {
        sub_agent_id: String,
        role: String,
        status: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
    },
    CommsRoomOpened {
        room_id: RoomId,
        title: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        topic: String,
        #[serde(default)]
        participant_agent_ids: Vec<AgentId>,
    },
    CommsRoomClosed {
        room_id: String,
        title: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        closed_by_agent_name: Option<String>,
    },
    QuestionRequested {
        question_id: String,
        source_kind: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        comms_room_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        comms_room_title: Option<String>,
        title: String,
    },
    QuestionAnswered {
        question_id: String,
        source_kind: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        comms_room_id: Option<String>,
        status: String,
    },
    TurnCompleted {
        final_text: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        model: Option<String>,
    },
    TurnInterrupted {
        #[serde(skip_serializing_if = "Option::is_none")]
        partial_text: Option<String>,
        reason: String,
    },
    TurnFailed {
        error: String,
        retryable: bool,
    },
}

impl ChatTurnEvent {
    /// Returns the normalized [`ChatTurnEventKind`] discriminant for this event.
    pub const fn kind(&self) -> ChatTurnEventKind {
        match self {
            Self::TurnStarted { .. } => ChatTurnEventKind::TurnStarted,
            Self::DeltaText { .. } => ChatTurnEventKind::DeltaText,
            Self::ToolCallStarted { .. } => ChatTurnEventKind::ToolCallStarted,
            Self::ToolCallCompleted { .. } => ChatTurnEventKind::ToolCallCompleted,
            Self::ApprovalRequested { .. } => ChatTurnEventKind::ApprovalRequested,
            Self::ApprovalResolved { .. } => ChatTurnEventKind::ApprovalResolved,
            Self::CheckpointCreated { .. } => ChatTurnEventKind::CheckpointCreated,
            Self::ContextUsageUpdated { .. } => ChatTurnEventKind::ContextUsageUpdated,
            Self::ContextCompacted { .. } => ChatTurnEventKind::ContextCompacted,
            Self::SubAgentUpdated { .. } => ChatTurnEventKind::SubAgentUpdated,
            Self::CommsRoomOpened { .. } => ChatTurnEventKind::CommsRoomOpened,
            Self::CommsRoomClosed { .. } => ChatTurnEventKind::CommsRoomClosed,
            Self::QuestionRequested { .. } => ChatTurnEventKind::QuestionRequested,
            Self::QuestionAnswered { .. } => ChatTurnEventKind::QuestionAnswered,
            Self::TurnCompleted { .. } => ChatTurnEventKind::TurnCompleted,
            Self::TurnInterrupted { .. } => ChatTurnEventKind::TurnInterrupted,
            Self::TurnFailed { .. } => ChatTurnEventKind::TurnFailed,
        }
    }

    /// Serializes the event body into a JSON object suitable for `agent_chat_events.payload_json`.
    pub fn to_payload_json(&self) -> Value {
        match serde_json::to_value(self) {
            Ok(Value::Object(map)) => Value::Object(map),
            _ => json!({ "event_type": self.kind().as_str() }),
        }
    }
}

/// Mid-turn approval request forwarded by a live [`HarnessProvider`] to [`ChatApprovalBridge`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatApprovalRequest {
    pub action: ActionType,
    pub summary: String,
    pub repository: Option<String>,
}

/// Owner decision delivered through [`PendingChatApproval`] once a linked Decision Inbox card is
/// resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChatApprovalDecision {
    Approved {
        decision_card_id: DecisionCardId,
        resolution: String,
    },
    Rejected {
        decision_card_id: Option<DecisionCardId>,
        resolution: String,
        reason: Option<String>,
    },
}

impl ChatApprovalDecision {
    /// Returns `true` when the owner approved the requested action.
    pub const fn is_approved(&self) -> bool {
        matches!(self, Self::Approved { .. })
    }
}

/// Live pending approval waiter returned by [`ChatApprovalBridge::request_approval`].
///
/// Carries an RAII drop hook so turn cancellation, timeouts, or panics always unregister the
/// pending waiter cleanly without leaking entries.
pub struct PendingChatApproval {
    decision_card_id: DecisionCardId,
    receiver: oneshot::Receiver<ChatApprovalDecision>,
    on_drop: Option<Box<dyn FnOnce() -> bool + Send + Sync>>,
}

impl fmt::Debug for PendingChatApproval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingChatApproval")
            .field("decision_card_id", &self.decision_card_id)
            .finish()
    }
}

impl PendingChatApproval {
    /// Creates a new [`PendingChatApproval`] with an RAII cleanup hook invoked on drop (returning
    /// `true` when the waiter was still registered and removed by the cleanup hook).
    pub fn new(
        decision_card_id: DecisionCardId,
        receiver: oneshot::Receiver<ChatApprovalDecision>,
        on_drop: impl FnOnce() -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            decision_card_id,
            receiver,
            on_drop: Some(Box::new(on_drop)),
        }
    }

    /// Returns the persisted Decision Inbox card identifier for this pending approval.
    pub fn decision_card_id(&self) -> &DecisionCardId {
        &self.decision_card_id
    }

    /// Borrows the underlying oneshot receiver for racing against cancellation or deadlines.
    pub fn receiver_mut(&mut self) -> &mut oneshot::Receiver<ChatApprovalDecision> {
        &mut self.receiver
    }

    /// Atomically removes the waiter from the engine's pending map, returning `true` when this
    /// caller removed it (and therefore owns emitting the non-approved `ApprovalResolved` event),
    /// or `false` if `on_decision_card_resolved` already claimed and resolved it.
    pub fn take_waiter(&mut self) -> bool {
        self.on_drop
            .take()
            .map(|cleanup| cleanup())
            .unwrap_or(false)
    }
}

impl Drop for PendingChatApproval {
    fn drop(&mut self) {
        if let Some(cleanup) = self.on_drop.take() {
            let _ = cleanup();
        }
    }
}

/// Outcome of attempting to atomically cancel a still-pending Decision Inbox card in storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelApprovalOutcome {
    /// This call won the storage CAS and transitioned the pending card to rejected/cancelled.
    Cancelled,
    /// The card was already resolved concurrently (e.g., owner won the storage CAS).
    AlreadyResolved,
    /// Cancelling the card failed due to a transient storage/backend error.
    Failed,
}

/// Async bridge allowing live [`HarnessProvider`] turns to pause mid-turn on a Decision Inbox
/// approval card and resume once the owner resolves it.
#[async_trait]
pub trait ChatApprovalBridge: Send + Sync {
    /// Persists a Decision Inbox card, registers the waiter, and publishes `ApprovalRequested`
    /// (or publishes a non-terminal declined `ApprovalResolved` and returns `None` when required
    /// product/policy context is missing or the action requires exact-plan approval).
    async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval>;

    /// Atomically closes a still-pending Decision Inbox card in storage when a mid-turn approval
    /// times out, is interrupted, or disconnects before the owner resolves it.
    async fn cancel_approval(
        &self,
        _decision_card_id: &DecisionCardId,
        _resolution: &str,
        _reason: &str,
    ) -> CancelApprovalOutcome {
        CancelApprovalOutcome::Cancelled
    }

    /// Invoked immediately after an approval wait finishes and before the turn resumes its
    /// restored execution budget (e.g. to refresh a durable DB lease for the resumed run).
    /// Returns `false` if the turn's durable lease was lost and the turn must decline/abort
    /// rather than resuming execution.
    async fn on_approval_wait_finished(&self) -> bool {
        true
    }
}

/// Input context supplied to [`HarnessProvider::run_turn`].
#[derive(Clone)]
pub struct ChatProviderTurnRequest {
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub turn_id: ChatTurnId,
    pub turn_seq: i64,
    pub agent_id: AgentId,
    pub agent_name: String,
    pub agent_role: String,
    pub model: Option<String>,
    pub profile: Option<String>,
    pub prompt: String,
    pub workspace_context: String,
    pub history: Vec<(String, String)>,
    pub effective_autonomy: ChatAutonomyMode,
    pub working_directory: Option<String>,
    pub repository: Option<String>,
    pub base_ref: Option<String>,
    pub existing_handle: Option<Value>,
    pub mcp_bridge: Option<McpBridgeConfig>,
    pub timeout: Duration,
    /// Optional live mid-turn approval bridge wired by `ChatRuntimeEngine`.
    pub approval_bridge: Option<Arc<dyn ChatApprovalBridge>>,
    /// Optional bounded timeout per mid-turn approval pause. When `None`, waits indefinitely
    /// until the owner decides, the turn is interrupted, or the harness disconnects.
    pub approval_timeout: Option<Duration>,
}

impl fmt::Debug for ChatProviderTurnRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChatProviderTurnRequest")
            .field("org_id", &self.org_id)
            .field("session_id", &self.session_id)
            .field("turn_id", &self.turn_id)
            .field("turn_seq", &self.turn_seq)
            .field("agent_id", &self.agent_id)
            .field("effective_autonomy", &self.effective_autonomy)
            .field("working_directory", &self.working_directory)
            .field("repository", &self.repository)
            .field("base_ref", &self.base_ref)
            .field("has_existing_handle", &self.existing_handle.is_some())
            .field("mcp_bridge", &self.mcp_bridge)
            .field("timeout", &self.timeout)
            .field("has_approval_bridge", &self.approval_bridge.is_some())
            .field("approval_timeout", &self.approval_timeout)
            .finish()
    }
}

/// Output returned by [`HarnessProvider::run_turn`] upon completion or graceful interruption.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatProviderTurnOutput {
    /// Updated upstream runtime handle JSON object to persist in `agent_chat_runtime_handles`.
    pub new_handle: Option<Value>,
    /// Final assembled text (or partial text when `interrupted == true`).
    pub final_text: Option<String>,
    /// Model reported by the upstream provider, if any.
    pub model: Option<String>,
    /// `true` when the turn terminated due to a graceful interrupt request.
    pub interrupted: bool,
}

/// Input context supplied to [`HarnessProvider::compact_session`].
#[derive(Debug, Clone)]
pub struct ChatSessionCompactRequest {
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub existing_handle: Value,
    pub working_directory: Option<String>,
    pub timeout: Duration,
}

/// Output returned by [`HarnessProvider::compact_session`] on native compaction success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatSessionCompactOutput {
    /// Updated upstream runtime handle JSON object to persist, if refreshed by the harness.
    pub updated_handle: Option<Value>,
    /// Post-compaction context token usage reported by the harness, if available.
    pub used_tokens: Option<u64>,
    /// Post-compaction context window size reported by the harness, if available.
    pub max_tokens: Option<u64>,
}

/// Secret-free error returned by [`HarnessProvider`] operations.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ChatProviderError {
    #[error("chat harness provider is not configured")]
    Unconfigured,
    #[error("unsupported provider capability: {0}")]
    UnsupportedCapability(&'static str),
    #[error("upstream runtime session handle expired or invalidated: {reason}")]
    HandleExpired { reason: String },
    #[error("requested chat turn is not currently running")]
    TurnNotRunning,
    #[error("chat turn interrupted: {reason}")]
    Interrupted {
        partial_text: Option<String>,
        reason: String,
    },
    #[error("chat harness provider unavailable: {reason}")]
    Unavailable { reason: String, retryable: bool },
}
