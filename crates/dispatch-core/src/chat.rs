use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use utoipa::ToSchema;

use crate::domain::ActionType;
use crate::ids::{ProductId, ProjectId, TicketId};
use crate::policy::{ProductPolicy, RepoIdentifier};

/// Maximum length in characters for an interactive agent chat session title.
pub const MAX_CHAT_SESSION_TITLE_LEN: usize = 160;

/// Maximum length in UTF-8 bytes (and therefore characters) for a single chat message body.
pub const MAX_CHAT_MESSAGE_CONTENT_LEN: usize = 8192;

/// Maximum length in characters for a chat session Git base ref.
pub const MAX_CHAT_BASE_REF_LEN: usize = 200;

/// Validation errors returned when constructing or mutating interactive agent chat entities.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ChatError {
    #[error("{field} must not be empty")]
    EmptyField { field: &'static str },
    #[error("{field} exceeds maximum length of {max}")]
    TooLong { field: &'static str, max: usize },
    #[error("unknown chat scope kind `{0}`")]
    InvalidScopeKind(String),
    #[error("unknown chat session status `{0}`")]
    InvalidSessionStatus(String),
    #[error("unknown chat message role `{0}`")]
    InvalidMessageRole(String),
    #[error("unknown chat message status `{0}`")]
    InvalidMessageStatus(String),
    #[error("unknown chat autonomy mode `{0}`")]
    InvalidAutonomyMode(String),
    #[error("unknown chat turn mode `{0}`")]
    InvalidTurnMode(String),
    #[error("unknown chat turn status `{0}`")]
    InvalidTurnStatus(String),
    #[error("unknown chat turn event kind `{0}`")]
    InvalidTurnEventKind(String),
    #[error(
        "chat session autonomy override `{requested_mode}` cannot exceed agent autonomy mode `{agent_mode}`"
    )]
    AutonomyEscalation {
        agent_mode: ChatAutonomyMode,
        requested_mode: ChatAutonomyMode,
    },
    #[error("{field} contains disallowed control characters")]
    InvalidCharacters { field: &'static str },
    #[error("invalid chat base ref `{0}`")]
    InvalidBaseRef(String),
    #[error("{0}")]
    InvalidScopeBinding(&'static str),
}

/// Entity scope kind attached to a persistent interactive agent chat session.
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
pub enum ChatScopeKind {
    #[default]
    Workspace,
    Product,
    Project,
    Ticket,
}

impl ChatScopeKind {
    pub const ALL: [Self; 4] = [Self::Workspace, Self::Product, Self::Project, Self::Ticket];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Workspace => "workspace",
            Self::Product => "product",
            Self::Project => "project",
            Self::Ticket => "ticket",
        }
    }
}

impl fmt::Display for ChatScopeKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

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

/// Lifecycle status of an interactive agent chat session.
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
pub enum ChatSessionStatus {
    #[default]
    Active,
    Archived,
}

impl ChatSessionStatus {
    pub const ALL: [Self; 2] = [Self::Active, Self::Archived];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Archived => "archived",
        }
    }

    pub const fn is_archived(self) -> bool {
        matches!(self, Self::Archived)
    }
}

impl fmt::Display for ChatSessionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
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

/// Participant role of a persisted interactive agent chat message.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ChatMessageRole {
    Owner,
    Agent,
    System,
}

impl ChatMessageRole {
    pub const ALL: [Self; 3] = [Self::Owner, Self::Agent, Self::System];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Owner => "owner",
            Self::Agent => "agent",
            Self::System => "system",
        }
    }
}

impl fmt::Display for ChatMessageRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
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

/// Delivery/completion status of a persisted interactive agent chat message.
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
pub enum ChatMessageStatus {
    #[default]
    Completed,
    Unavailable,
    Error,
}

impl ChatMessageStatus {
    pub const ALL: [Self; 3] = [Self::Completed, Self::Unavailable, Self::Error];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Unavailable => "unavailable",
            Self::Error => "error",
        }
    }
}

impl fmt::Display for ChatMessageStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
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

/// Per-agent hire-time chat autonomy mode with monotonic attenuation semantics:
/// `PlanReadOnly < ApprovalRequired < AutoEdit < AutoApprove < FullAccess`.
///
/// Effective chat session autonomy is strictly capped by `agent.chat_autonomy_mode` AND any
/// attached [`ProductPolicy`]. An individual chat session may optionally step down via
/// `autonomy_override`, but can never escalate above the hired agent's mode or product policy.
/// `AutoApprove` is harness-capability-gated (currently supported on Codex only).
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
pub enum ChatAutonomyMode {
    PlanReadOnly,
    #[default]
    ApprovalRequired,
    AutoEdit,
    AutoApprove,
    FullAccess,
}

impl ChatAutonomyMode {
    pub const ALL: [Self; 5] = [
        Self::PlanReadOnly,
        Self::ApprovalRequired,
        Self::AutoEdit,
        Self::AutoApprove,
        Self::FullAccess,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PlanReadOnly => "plan_read_only",
            Self::ApprovalRequired => "approval_required",
            Self::AutoEdit => "auto_edit",
            Self::AutoApprove => "auto_approve",
            Self::FullAccess => "full_access",
        }
    }

    /// Monotonic privilege rank (`0` = read-only, `1` = approval-required, `2` = auto-edit,
    /// `3` = auto-approve, `4` = full-access).
    pub const fn rank(self) -> u8 {
        match self {
            Self::PlanReadOnly => 0,
            Self::ApprovalRequired => 1,
            Self::AutoEdit => 2,
            Self::AutoApprove => 3,
            Self::FullAccess => 4,
        }
    }

    /// Returns `true` when `override_mode` is equal to or stricter than `self`.
    pub const fn allows_step_down_to(self, override_mode: Self) -> bool {
        override_mode.rank() <= self.rank()
    }

    /// Returns the stricter (lower-privilege) of two autonomy modes.
    pub const fn cap(self, ceiling: Self) -> Self {
        if self.rank() <= ceiling.rank() {
            self
        } else {
            ceiling
        }
    }
}

impl fmt::Display for ChatAutonomyMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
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

/// Evaluated effective autonomy for a chat session after applying monotonic attenuation across
/// the hired agent mode, optional session `autonomy_override`, and attached [`ProductPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct EffectiveChatAutonomy {
    pub agent_mode: ChatAutonomyMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub session_override: Option<ChatAutonomyMode>,
    pub effective_mode: ChatAutonomyMode,
    pub capped_by_policy: bool,
    pub can_auto_merge: bool,
}

/// Validates that an optional session-level `autonomy_override` strictly steps down (or matches)
/// the hired agent's `agent_mode` and never escalates privileges.
pub fn validate_session_autonomy_override(
    agent_mode: ChatAutonomyMode,
    requested_override: ChatAutonomyMode,
) -> Result<ChatAutonomyMode, ChatError> {
    if !agent_mode.allows_step_down_to(requested_override) {
        return Err(ChatError::AutonomyEscalation {
            agent_mode,
            requested_mode: requested_override,
        });
    }
    Ok(requested_override)
}

/// Defense-in-depth runtime clamp: monotonically steps down `AutoApprove` to `AutoEdit`
/// when the target [`crate::RuntimeKind`] does not support promptless `AutoApprove`.
pub const fn clamp_autonomy_for_runtime(
    runtime: crate::RuntimeKind,
    mode: ChatAutonomyMode,
) -> ChatAutonomyMode {
    if matches!(mode, ChatAutonomyMode::AutoApprove) && !runtime.supports_auto_approve() {
        ChatAutonomyMode::AutoEdit
    } else {
        mode
    }
}

/// Computes effective chat session autonomy by monotonically capping `agent_mode` with any
/// `session_override` and attached [`ProductPolicy`] (`allowed_repositories`, `allowed_actions`,
/// and `auto_merge_repositories`).
pub fn compute_effective_chat_autonomy(
    agent_mode: ChatAutonomyMode,
    session_override: Option<ChatAutonomyMode>,
    product_policy: Option<&ProductPolicy>,
    auto_merge_repositories: &[String],
    repository: Option<&RepoIdentifier>,
) -> EffectiveChatAutonomy {
    let base_mode = match session_override {
        Some(ov) => agent_mode.cap(ov),
        None => agent_mode,
    };

    let mut effective_mode = base_mode;
    let mut capped_by_policy = false;
    let mut can_auto_merge = false;

    if let Some(policy) = product_policy {
        if let Some(repo) = repository {
            if !policy.scope.repositories().contains(repo) {
                effective_mode = ChatAutonomyMode::PlanReadOnly;
            } else {
                can_auto_merge = policy
                    .scope
                    .actions()
                    .contains(&ActionType::MergePullRequest)
                    && auto_merge_repositories
                        .iter()
                        .any(|r| r.eq_ignore_ascii_case(repo.as_str()));
            }
        }

        let actions = policy.scope.actions();
        // Git-write-only policies (`PushCode` / `CreateBranch`) cap at workspace-scoped
        // `AutoApprove` (never elevating a ProductPolicy ceiling to unrestricted `FullAccess`).
        // Unattached workspace sessions (`product_policy.is_none()`) preserve `FullAccess`.
        let policy_ceiling = if actions.contains(&ActionType::PushCode)
            || actions.contains(&ActionType::CreateBranch)
        {
            ChatAutonomyMode::AutoApprove
        } else if actions.iter().any(|a| a.is_mutating()) {
            ChatAutonomyMode::ApprovalRequired
        } else {
            ChatAutonomyMode::PlanReadOnly
        };

        let next = effective_mode.cap(policy_ceiling);
        if next != base_mode {
            capped_by_policy = true;
        }
        effective_mode = next;
    }

    can_auto_merge = can_auto_merge && effective_mode.rank() >= ChatAutonomyMode::AutoEdit.rank();

    EffectiveChatAutonomy {
        agent_mode,
        session_override,
        effective_mode,
        capped_by_policy,
        can_auto_merge,
    }
}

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

/// Validates a Git base ref name attached to an opt-in repo-bound chat session.
///
/// Rejects NUL/control characters, whitespace, flag-like leading `-`, path traversal (`..`),
/// leading/trailing `/`, and `.lock` suffixes so the ref is safe to pass to Git CLI commands.
pub fn validate_chat_base_ref(raw: &str) -> Result<String, ChatError> {
    if raw.contains('\0') {
        return Err(ChatError::InvalidCharacters {
            field: "chat base_ref",
        });
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ChatError::EmptyField {
            field: "chat base_ref",
        });
    }
    if trimmed.len() > MAX_CHAT_BASE_REF_LEN {
        return Err(ChatError::TooLong {
            field: "chat base_ref",
            max: MAX_CHAT_BASE_REF_LEN,
        });
    }
    let segments_valid = trimmed.split('/').all(|seg| {
        !seg.is_empty() && !seg.starts_with('.') && !seg.ends_with('.') && !seg.ends_with(".lock")
    });
    let valid = !trimmed.starts_with('-')
        && !trimmed.starts_with('/')
        && !trimmed.ends_with('/')
        && !trimmed.contains("..")
        && !trimmed.contains("//")
        && !trimmed.contains("@{")
        && segments_valid
        && trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'/'));
    if !valid {
        return Err(ChatError::InvalidBaseRef(trimmed.to_string()));
    }
    Ok(trimmed.to_string())
}

/// Validates and trims a chat session title (1..=[`MAX_CHAT_SESSION_TITLE_LEN`] characters).
///
/// Rejects NUL bytes and ASCII/Unicode control characters so titles remain single-line and
/// PostgreSQL UTF-8 safe.
pub fn validate_chat_session_title(raw: &str) -> Result<String, ChatError> {
    if raw.contains('\0') {
        return Err(ChatError::InvalidCharacters {
            field: "chat session title",
        });
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ChatError::EmptyField {
            field: "chat session title",
        });
    }
    if trimmed.chars().any(char::is_control) {
        return Err(ChatError::InvalidCharacters {
            field: "chat session title",
        });
    }
    if trimmed.chars().count() > MAX_CHAT_SESSION_TITLE_LEN {
        return Err(ChatError::TooLong {
            field: "chat session title",
            max: MAX_CHAT_SESSION_TITLE_LEN,
        });
    }
    Ok(trimmed.to_string())
}

/// Validates and trims chat message content (non-empty, NUL-free, bounded to
/// [`MAX_CHAT_MESSAGE_CONTENT_LEN`] UTF-8 bytes and characters).
pub fn validate_chat_message_content(raw: &str) -> Result<String, ChatError> {
    if raw.contains('\0') {
        return Err(ChatError::InvalidCharacters {
            field: "chat message content",
        });
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ChatError::EmptyField {
            field: "chat message content",
        });
    }
    if trimmed.len() > MAX_CHAT_MESSAGE_CONTENT_LEN
        || trimmed.chars().count() > MAX_CHAT_MESSAGE_CONTENT_LEN
    {
        return Err(ChatError::TooLong {
            field: "chat message content",
            max: MAX_CHAT_MESSAGE_CONTENT_LEN,
        });
    }
    Ok(trimmed.to_string())
}

/// Validates that optional entity scope foreign keys strictly match `scope_kind`.
pub fn validate_chat_scope_binding(
    scope_kind: ChatScopeKind,
    product_id: Option<&ProductId>,
    project_id: Option<&ProjectId>,
    ticket_id: Option<&TicketId>,
) -> Result<(), ChatError> {
    match scope_kind {
        ChatScopeKind::Workspace => {
            if product_id.is_some() || project_id.is_some() || ticket_id.is_some() {
                return Err(ChatError::InvalidScopeBinding(
                    "workspace-scoped chat sessions must not specify product_id, project_id, or ticket_id",
                ));
            }
        }
        ChatScopeKind::Product => {
            if product_id.is_none() || project_id.is_some() || ticket_id.is_some() {
                return Err(ChatError::InvalidScopeBinding(
                    "product-scoped chat sessions require product_id and must not specify project_id or ticket_id",
                ));
            }
        }
        ChatScopeKind::Project => {
            if product_id.is_none() || project_id.is_none() || ticket_id.is_some() {
                return Err(ChatError::InvalidScopeBinding(
                    "project-scoped chat sessions require product_id and project_id and must not specify ticket_id",
                ));
            }
        }
        ChatScopeKind::Ticket => {
            if product_id.is_none() || project_id.is_none() || ticket_id.is_none() {
                return Err(ChatError::InvalidScopeBinding(
                    "ticket-scoped chat sessions require product_id, project_id, and ticket_id",
                ));
            }
        }
    }
    Ok(())
}

/// Builds a bounded default chat session title when the caller omits `title`.
pub fn default_chat_session_title(agent_name: &str, scope_label: Option<&str>) -> String {
    let sanitize = |raw: &str| -> String {
        raw.chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect::<String>()
            .trim()
            .to_string()
    };
    let agent_clean = sanitize(agent_name);
    let agent_part = if agent_clean.is_empty() {
        "Agent"
    } else {
        agent_clean.as_str()
    };
    let scope_clean = scope_label.map(sanitize).filter(|s| !s.is_empty());
    let candidate = match scope_clean.as_deref() {
        Some(label) => format!("{label} · {agent_part}"),
        None => format!("Chat with {agent_part}"),
    };
    let trimmed: String = candidate
        .chars()
        .take(MAX_CHAT_SESSION_TITLE_LEN)
        .collect::<String>()
        .trim()
        .to_string();
    if trimmed.is_empty() {
        "Agent Chat".to_string()
    } else {
        trimmed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chat_enums_roundtrip_json_and_from_str() {
        for kind in ChatScopeKind::ALL {
            let s = kind.as_str();
            assert_eq!(ChatScopeKind::from_str(s).unwrap(), kind);
            let json = serde_json::to_string(&kind).unwrap();
            assert_eq!(serde_json::from_str::<ChatScopeKind>(&json).unwrap(), kind);
        }
        assert!(ChatScopeKind::from_str("unknown").is_err());

        for status in ChatSessionStatus::ALL {
            let s = status.as_str();
            assert_eq!(ChatSessionStatus::from_str(s).unwrap(), status);
            let json = serde_json::to_string(&status).unwrap();
            assert_eq!(
                serde_json::from_str::<ChatSessionStatus>(&json).unwrap(),
                status
            );
        }
        assert!(ChatSessionStatus::Archived.is_archived());
        assert!(!ChatSessionStatus::Active.is_archived());
        assert!(ChatSessionStatus::from_str("deleted").is_err());

        for role in ChatMessageRole::ALL {
            let s = role.as_str();
            assert_eq!(ChatMessageRole::from_str(s).unwrap(), role);
            let json = serde_json::to_string(&role).unwrap();
            assert_eq!(
                serde_json::from_str::<ChatMessageRole>(&json).unwrap(),
                role
            );
        }
        assert!(ChatMessageRole::from_str("tool").is_err());

        for status in ChatMessageStatus::ALL {
            let s = status.as_str();
            assert_eq!(ChatMessageStatus::from_str(s).unwrap(), status);
            let json = serde_json::to_string(&status).unwrap();
            assert_eq!(
                serde_json::from_str::<ChatMessageStatus>(&json).unwrap(),
                status
            );
        }
        assert!(ChatMessageStatus::from_str("pending").is_err());
    }

    #[test]
    fn title_content_and_scope_binding_validations_enforce_bounds() {
        assert_eq!(
            validate_chat_session_title("  Release Readiness  ").unwrap(),
            "Release Readiness"
        );
        assert!(matches!(
            validate_chat_session_title("   "),
            Err(ChatError::EmptyField { .. })
        ));
        assert!(matches!(
            validate_chat_session_title(&"a".repeat(MAX_CHAT_SESSION_TITLE_LEN + 1)),
            Err(ChatError::TooLong { .. })
        ));
        assert!(matches!(
            validate_chat_session_title("Bad\0Title"),
            Err(ChatError::InvalidCharacters { .. })
        ));
        assert!(matches!(
            validate_chat_session_title("Line1\nLine2"),
            Err(ChatError::InvalidCharacters { .. })
        ));

        assert_eq!(
            validate_chat_message_content("  Check blockers\nplease  ").unwrap(),
            "Check blockers\nplease"
        );
        assert!(matches!(
            validate_chat_message_content("bad\0body"),
            Err(ChatError::InvalidCharacters { .. })
        ));
        assert!(matches!(
            validate_chat_message_content("\n\t  "),
            Err(ChatError::EmptyField { .. })
        ));
        assert!(matches!(
            validate_chat_message_content(&"x".repeat(MAX_CHAT_MESSAGE_CONTENT_LEN + 1)),
            Err(ChatError::TooLong { .. })
        ));

        let prod = ProductId::new("prod_core").unwrap();
        let proj = ProjectId::new("proj_1").unwrap();
        let tkt = TicketId::new("tkt_1").unwrap();

        assert!(validate_chat_scope_binding(ChatScopeKind::Workspace, None, None, None).is_ok());
        assert!(
            validate_chat_scope_binding(ChatScopeKind::Workspace, Some(&prod), None, None).is_err()
        );
        assert!(
            validate_chat_scope_binding(ChatScopeKind::Product, Some(&prod), None, None).is_ok()
        );
        assert!(validate_chat_scope_binding(ChatScopeKind::Product, None, None, None).is_err());
        assert!(
            validate_chat_scope_binding(ChatScopeKind::Product, Some(&prod), Some(&proj), None)
                .is_err()
        );
        assert!(
            validate_chat_scope_binding(ChatScopeKind::Project, Some(&prod), Some(&proj), None)
                .is_ok()
        );
        assert!(
            validate_chat_scope_binding(
                ChatScopeKind::Project,
                Some(&prod),
                Some(&proj),
                Some(&tkt)
            )
            .is_err()
        );
        assert!(
            validate_chat_scope_binding(
                ChatScopeKind::Ticket,
                Some(&prod),
                Some(&proj),
                Some(&tkt)
            )
            .is_ok()
        );
        assert!(
            validate_chat_scope_binding(ChatScopeKind::Ticket, Some(&prod), None, Some(&tkt))
                .is_err()
        );

        assert_eq!(
            default_chat_session_title("Codex Builder", None),
            "Chat with Codex Builder"
        );
        assert_eq!(
            default_chat_session_title("Codex Builder", Some("Dispatch Core")),
            "Dispatch Core · Codex Builder"
        );
        let long_title = default_chat_session_title(&"A".repeat(200), Some(&"P".repeat(200)));
        assert!(long_title.chars().count() <= MAX_CHAT_SESSION_TITLE_LEN);
        assert!(validate_chat_session_title(&long_title).is_ok());
    }

    #[test]
    fn autonomy_mode_monotonic_attenuation_and_turn_enums() {
        for mode in ChatAutonomyMode::ALL {
            assert_eq!(ChatAutonomyMode::from_str(mode.as_str()).unwrap(), mode);
            let json = serde_json::to_string(&mode).unwrap();
            assert_eq!(
                serde_json::from_str::<ChatAutonomyMode>(&json).unwrap(),
                mode
            );
        }
        assert_eq!(
            ChatAutonomyMode::default(),
            ChatAutonomyMode::ApprovalRequired
        );
        assert!(ChatAutonomyMode::FullAccess.allows_step_down_to(ChatAutonomyMode::AutoApprove));
        assert!(ChatAutonomyMode::AutoApprove.allows_step_down_to(ChatAutonomyMode::AutoEdit));
        assert!(ChatAutonomyMode::AutoEdit.allows_step_down_to(ChatAutonomyMode::PlanReadOnly));
        assert!(
            ChatAutonomyMode::ApprovalRequired.allows_step_down_to(ChatAutonomyMode::PlanReadOnly)
        );
        assert!(
            !ChatAutonomyMode::PlanReadOnly.allows_step_down_to(ChatAutonomyMode::ApprovalRequired)
        );
        assert!(
            !ChatAutonomyMode::ApprovalRequired.allows_step_down_to(ChatAutonomyMode::AutoEdit)
        );
        assert!(!ChatAutonomyMode::AutoEdit.allows_step_down_to(ChatAutonomyMode::AutoApprove));
        assert!(!ChatAutonomyMode::AutoApprove.allows_step_down_to(ChatAutonomyMode::FullAccess));

        // Verify harness-gated AutoApprove capability helpers.
        assert!(crate::RuntimeKind::Codex.supports_auto_approve());
        assert!(!crate::RuntimeKind::Antigravity.supports_auto_approve());
        assert!(!crate::RuntimeKind::CursorCloud.supports_auto_approve());
        assert!(
            crate::RuntimeKind::Codex
                .supported_chat_autonomy_modes()
                .contains(&ChatAutonomyMode::AutoApprove)
        );
        assert!(
            !crate::RuntimeKind::Antigravity
                .supported_chat_autonomy_modes()
                .contains(&ChatAutonomyMode::AutoApprove)
        );
        assert!(
            !crate::RuntimeKind::CursorCloud
                .supported_chat_autonomy_modes()
                .contains(&ChatAutonomyMode::AutoApprove)
        );
        for rt in crate::RuntimeKind::ALL {
            assert!(
                rt.supported_chat_autonomy_modes()
                    .contains(&ChatAutonomyMode::FullAccess)
            );
        }

        assert!(
            validate_session_autonomy_override(
                ChatAutonomyMode::PlanReadOnly,
                ChatAutonomyMode::AutoEdit
            )
            .is_err()
        );
        assert_eq!(
            validate_session_autonomy_override(
                ChatAutonomyMode::AutoEdit,
                ChatAutonomyMode::ApprovalRequired
            )
            .unwrap(),
            ChatAutonomyMode::ApprovalRequired
        );

        let org_id = crate::OrgId::new("org_test").unwrap();
        let product_id = ProductId::new("prod_test").unwrap();
        let repo = RepoIdentifier::parse("acme/app").unwrap();
        let other_repo = RepoIdentifier::parse("acme/other").unwrap();
        let read_only_policy = ProductPolicy::new(
            org_id.clone(),
            product_id.clone(),
            crate::PolicyScope::new([repo.clone()], [], [ActionType::ReadRepo]).unwrap(),
        );
        let eff_ro = compute_effective_chat_autonomy(
            ChatAutonomyMode::AutoEdit,
            None,
            Some(&read_only_policy),
            &[],
            Some(&repo),
        );
        assert_eq!(eff_ro.effective_mode, ChatAutonomyMode::PlanReadOnly);
        assert!(eff_ro.capped_by_policy);

        let edit_policy = ProductPolicy::new(
            org_id,
            product_id,
            crate::PolicyScope::new(
                [repo.clone()],
                [],
                [
                    ActionType::ReadRepo,
                    ActionType::PushCode,
                    ActionType::MergePullRequest,
                ],
            )
            .unwrap(),
        );
        let eff_allowed = compute_effective_chat_autonomy(
            ChatAutonomyMode::AutoEdit,
            None,
            Some(&edit_policy),
            &["acme/app".to_string()],
            Some(&repo),
        );
        assert_eq!(eff_allowed.effective_mode, ChatAutonomyMode::AutoEdit);
        assert!(!eff_allowed.capped_by_policy);
        assert!(eff_allowed.can_auto_merge);

        // Under a PushCode-only ProductPolicy, AutoApprove is preserved while FullAccess is
        // monotonically capped below FullAccess (`AutoApprove`, with `capped_by_policy = true`).
        // Unattached workspace sessions (`product_policy = None`) preserve FullAccess.
        let eff_auto_approve = compute_effective_chat_autonomy(
            ChatAutonomyMode::AutoApprove,
            None,
            Some(&edit_policy),
            &["acme/app".to_string()],
            Some(&repo),
        );
        assert_eq!(
            eff_auto_approve.effective_mode,
            ChatAutonomyMode::AutoApprove
        );
        assert!(!eff_auto_approve.capped_by_policy);
        assert!(eff_auto_approve.can_auto_merge);

        let eff_full_access_policy = compute_effective_chat_autonomy(
            ChatAutonomyMode::FullAccess,
            None,
            Some(&edit_policy),
            &["acme/app".to_string()],
            Some(&repo),
        );
        assert_eq!(
            eff_full_access_policy.effective_mode,
            ChatAutonomyMode::AutoApprove
        );
        assert!(eff_full_access_policy.capped_by_policy);
        assert!(eff_full_access_policy.can_auto_merge);
        assert_eq!(
            clamp_autonomy_for_runtime(
                crate::RuntimeKind::Antigravity,
                eff_full_access_policy.effective_mode
            ),
            ChatAutonomyMode::AutoEdit
        );
        assert_eq!(
            clamp_autonomy_for_runtime(
                crate::RuntimeKind::Codex,
                eff_full_access_policy.effective_mode
            ),
            ChatAutonomyMode::AutoApprove
        );

        let eff_full_access_workspace =
            compute_effective_chat_autonomy(ChatAutonomyMode::FullAccess, None, None, &[], None);
        assert_eq!(
            eff_full_access_workspace.effective_mode,
            ChatAutonomyMode::FullAccess
        );
        assert!(!eff_full_access_workspace.capped_by_policy);

        let eff_full_ro = compute_effective_chat_autonomy(
            ChatAutonomyMode::FullAccess,
            None,
            Some(&read_only_policy),
            &["acme/app".to_string()],
            Some(&repo),
        );
        assert_eq!(eff_full_ro.effective_mode, ChatAutonomyMode::PlanReadOnly);
        assert!(eff_full_ro.capped_by_policy);
        assert!(!eff_full_ro.can_auto_merge);

        // Step-down to PlanReadOnly or ApprovalRequired MUST disable auto-merge even when the
        // product policy allows MergePullRequest + auto_merge_repositories.
        let eff_plan_ro = compute_effective_chat_autonomy(
            ChatAutonomyMode::AutoEdit,
            Some(ChatAutonomyMode::PlanReadOnly),
            Some(&edit_policy),
            &["acme/app".to_string()],
            Some(&repo),
        );
        assert_eq!(eff_plan_ro.effective_mode, ChatAutonomyMode::PlanReadOnly);
        assert!(!eff_plan_ro.can_auto_merge);

        let eff_approval = compute_effective_chat_autonomy(
            ChatAutonomyMode::ApprovalRequired,
            None,
            Some(&edit_policy),
            &["acme/app".to_string()],
            Some(&repo),
        );
        assert_eq!(
            eff_approval.effective_mode,
            ChatAutonomyMode::ApprovalRequired
        );
        assert!(!eff_approval.can_auto_merge);

        let eff_disallowed_repo = compute_effective_chat_autonomy(
            ChatAutonomyMode::AutoEdit,
            None,
            Some(&edit_policy),
            &["acme/app".to_string()],
            Some(&other_repo),
        );
        assert_eq!(
            eff_disallowed_repo.effective_mode,
            ChatAutonomyMode::PlanReadOnly
        );
        assert!(eff_disallowed_repo.capped_by_policy);
        assert!(!eff_disallowed_repo.can_auto_merge);

        for mode in ChatTurnMode::ALL {
            assert_eq!(ChatTurnMode::from_str(mode.as_str()).unwrap(), mode);
        }
        for status in ChatTurnStatus::ALL {
            assert_eq!(ChatTurnStatus::from_str(status.as_str()).unwrap(), status);
        }
        for kind in ChatTurnEventKind::ALL {
            assert_eq!(ChatTurnEventKind::from_str(kind.as_str()).unwrap(), kind);
        }

        assert_eq!(validate_chat_base_ref("main").unwrap(), "main");
        assert_eq!(
            validate_chat_base_ref("release/v1.2").unwrap(),
            "release/v1.2"
        );
        assert!(validate_chat_base_ref("../escape").is_err());
        assert!(validate_chat_base_ref("--upload-pack=sh").is_err());
        assert!(validate_chat_base_ref("refs/heads/foo.lock").is_err());
        assert!(validate_chat_base_ref("foo/.bar").is_err());
        assert!(validate_chat_base_ref("foo/bar.").is_err());
        assert!(validate_chat_base_ref("foo.lock/bar").is_err());
        assert!(validate_chat_base_ref("foo//bar").is_err());
    }
}
