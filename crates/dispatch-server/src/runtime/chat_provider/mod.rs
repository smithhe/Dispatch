//! Capability-declaring multi-harness chat provider abstraction and first-class runtime
//! implementations (`Codex`, `CursorCloud`, `Antigravity`, plus deterministic `MockHarnessProvider`).
//!
//! Designed so additional chat harnesses (e.g. Claude Code, OpenCode, etc.) can be added as
//! standalone adapter modules implementing [`HarnessProvider`] without modifying turn orchestration.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dispatch_core::{
    ActionType, AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnEventKind, ChatTurnId,
    DecisionCardId, OrgId, RoomId, RuntimeKind,
};
use dispatch_kernels::runtime::acp_policy::{
    self as kernel_acp, AcpAutoAllowReason, AcpDeclineReason, AcpPermissionDecision,
    ApprovalDecision, LeaseActive, OperationFacts, PermissionOptionSelection,
};
use dispatch_kernels::runtime::codex_compact::{
    self as kernel_compact, CodexCompactMachine, CompactErrorId, CompactErrorKind,
    CompactEvent as KernelCompactEvent, CompactExitResolution, CompactTokenUsage,
    CompactTransportResolution, CompactTurnOutcome, TurnKey,
};
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use rand::RngCore as _;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use utoipa::ToSchema;

use crate::writing::config::{AcpHarnessConfig, DEFAULT_ACP_ARGS, DEFAULT_ACP_BINARY};

use super::codex::CodexAdapterConfig;
use super::cursor_cloud::{CursorCloudAdapterConfig, normalize_cursor_repository};
use super::os_sandbox::AcpOsSandboxMode;
use super::types::{McpBridgeConfig, RuntimeSecret};
use super::{
    DEFAULT_MAX_RESPONSE_BYTES, build_secure_http_client, build_session_url,
    ensure_persistent_restricted_dir, read_bounded_http_body, read_redacted_error_snippet,
    redact_secrets, signal_process_group,
};

mod normalization;
mod permissions;
mod workspace;

pub(crate) use normalization::sanitize_provider_text;
pub use normalization::{
    normalize_acp_notification, normalize_acp_notification_with_subagents,
    normalize_codex_notification, sanitize_provider_event,
};
#[cfg(test)]
pub(crate) use permissions::{is_safe_read_only_shell_argv, is_safe_read_only_shell_command};

#[allow(unused_imports)]
use normalization::*;
#[allow(unused_imports)]
use permissions::*;
#[allow(unused_imports)]
use workspace::*;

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

/// Pluggable multi-harness chat execution provider scoped per runtime instance.
#[async_trait]
pub trait HarnessProvider: Send + Sync {
    /// Returns the [`RuntimeKind`] implemented by this provider.
    fn runtime_kind(&self) -> RuntimeKind;

    /// Returns secret-free metadata, model catalog, configuration status, and capability flags.
    fn descriptor(&self) -> HarnessProviderDescriptor;

    /// Returns the declared [`HarnessCapabilities`] of this provider instance.
    fn capabilities(&self) -> HarnessCapabilities {
        self.descriptor().capabilities
    }

    /// Starts or resumes a chat turn, streaming normalized [`ChatTurnEvent`] values over `event_tx`.
    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError>;

    /// Delivers mid-turn steering guidance to a running turn when `supports_steer` is `true`.
    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError>;

    /// Requests graceful cancellation of an actively running turn.
    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError>;

    /// Triggers harness-native context compaction on an existing persisted runtime session when
    /// `supports_native_compact` is `true`.
    async fn compact_session(
        &self,
        _req: ChatSessionCompactRequest,
    ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
        Err(ChatProviderError::UnsupportedCapability("compact_session"))
    }

    /// Terminates and evicts any pooled live process/connection associated with
    /// `(org_id, session_id)` (e.g., on session archive or checkpoint rollback).
    async fn evict_session(&self, _org_id: &OrgId, _session_id: &ChatSessionId) {}

    /// Terminates and evicts all pooled live processes/connections owned by this provider
    /// (e.g., on shutdown, provider replacement, auth mutation, or logout).
    async fn evict_all_sessions(&self) {}
}

/// Default local Cursor ACP binary (`cursor-agent`).
pub const DEFAULT_CURSOR_ACP_BINARY: &str = "cursor-agent";
/// Default CLI arguments for Cursor Local ACP (`cursor-agent acp`).
pub const DEFAULT_CURSOR_ACP_ARGS: &[&str] = &["acp"];
/// Default ACP handshake timeout for interactive chat/comms sessions (45 seconds to accommodate
/// cold CLI startup, upstream auth/config fetches, and MCP preloading during `session/new`).
pub const DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(45);
/// Upper ceiling for ACP chat handshake timeout (60 seconds).
pub const MAX_ACP_CHAT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(60);
/// Default timeout waiting for an ACP harness to settle an in-flight `session/prompt` after
/// `session/cancel` during a mid-turn steer (decoupled from the 200ms `DEFAULT_ACP_CANCEL_GRACE`
/// used for hard stop teardown).
pub const DEFAULT_ACP_STEER_CANCEL_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Default)]
struct HarnessProviderRegistryInner {
    providers: BTreeMap<RuntimeKind, Arc<dyn HarnessProvider>>,
    org_providers: HashMap<OrgId, BTreeMap<RuntimeKind, Arc<dyn HarnessProvider>>>,
}

/// Hot-reloadable registry mapping [`RuntimeKind`] (and optional per-organization overrides) to
/// concrete [`HarnessProvider`] instances.
///
/// Cloning a [`HarnessProviderRegistry`] shares the underlying `Arc<RwLock<...>>` so updates
/// applied through the provider setup API immediately take effect across all cloned [`crate::AppState`]
/// handles without restarting `dispatch-server`.
#[derive(Clone, Default)]
pub struct HarnessProviderRegistry {
    inner: Arc<StdRwLock<HarnessProviderRegistryInner>>,
}

impl fmt::Debug for HarnessProviderRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HarnessProviderRegistry")
            .field("providers", &self.list_descriptors())
            .finish()
    }
}

impl HarnessProviderRegistry {
    /// Creates an empty [`HarnessProviderRegistry`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a deep, independent snapshot clone of this registry (used by builder helpers that
    /// want isolated mutations without mutating other instances).
    pub fn deep_clone(&self) -> Self {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        Self {
            inner: Arc::new(StdRwLock::new(guard.clone())),
        }
    }

    /// Creates a registry populated with all 3 first-class Dispatch runtimes (`Codex`,
    /// `CursorCloud`, `Antigravity`) in an honest unconfigured state.
    pub fn default_unconfigured() -> Self {
        let mut reg = Self::new();
        reg.register(Arc::new(CodexChatProvider::unconfigured()));
        reg.register(Arc::new(CursorCloudChatProvider::unconfigured()));
        reg.register(Arc::new(AntigravityChatProvider::unconfigured()));
        reg
    }

    /// Builds a registry from environment variables, wiring any configured live providers while
    /// keeping unconfigured first-class runtimes registered with `configured: false`.
    pub fn from_env_map(env: &HashMap<String, String>) -> Self {
        let mut reg = Self::default_unconfigured();

        if let Some(ws_url) = non_empty_env(env, "DISPATCH_CODEX_WS_URL") {
            let mut cfg = CodexAdapterConfig::new(ws_url);
            if let Some(tok) = non_empty_env(env, "DISPATCH_CODEX_AUTH_TOKEN") {
                cfg = cfg.with_auth_token(RuntimeSecret::new(tok));
            }
            if let Some(bin) = non_empty_env(env, "DISPATCH_MCP_BIN") {
                cfg = cfg.with_mcp_bin(bin);
            }
            match CodexChatProvider::new(cfg) {
                Ok(provider) => {
                    reg.register(Arc::new(provider));
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "ignoring invalid DISPATCH_CODEX_WS_URL chat provider configuration"
                    );
                }
            }
        }

        let cursor_local_enabled = env
            .get("DISPATCH_CURSOR_LOCAL_ACP_ENABLED")
            .map(|v| {
                matches!(
                    v.trim().to_ascii_lowercase().as_str(),
                    "true" | "1" | "yes" | "on"
                )
            })
            .unwrap_or(false);

        if let Some(api_key) = non_empty_env(env, "DISPATCH_CURSOR_CLOUD_API_KEY") {
            let base = non_empty_env(env, "DISPATCH_CURSOR_CLOUD_API_URL")
                .unwrap_or(super::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL);
            let allow_insecure_local =
                non_empty_env(env, "DISPATCH_ALLOW_INSECURE_LOCAL_PROVIDER_URLS")
                    .map(|raw| {
                        matches!(
                            raw.to_ascii_lowercase().as_str(),
                            "true" | "1" | "yes" | "on"
                        )
                    })
                    .unwrap_or(false);
            let allowed_api_hosts: Vec<String> = env
                .get("DISPATCH_ALLOWED_CURSOR_API_HOSTS")
                .map(|raw| {
                    raw.split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(|s| s.trim_end_matches('.').to_ascii_lowercase())
                        .collect()
                })
                .unwrap_or_default();
            let cfg = CursorCloudAdapterConfig::new(base, RuntimeSecret::new(api_key))
                .with_enforce_public_api_ip(!allow_insecure_local)
                .with_allowed_api_hosts(allowed_api_hosts);
            match CursorCloudChatProvider::new(cfg) {
                Ok(provider) => {
                    reg.register(Arc::new(provider));
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "ignoring invalid DISPATCH_CURSOR_CLOUD_API_URL chat provider configuration"
                    );
                }
            }
        } else if cursor_local_enabled {
            let binary = non_empty_env(env, "DISPATCH_CURSOR_ACP_BIN")
                .unwrap_or(DEFAULT_CURSOR_ACP_BINARY)
                .to_string();
            let args = match env.get("DISPATCH_CURSOR_ACP_ARGS") {
                Some(raw) => {
                    let parsed: Vec<String> = raw
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect();
                    if parsed.is_empty() {
                        DEFAULT_CURSOR_ACP_ARGS
                            .iter()
                            .map(|s| (*s).to_string())
                            .collect()
                    } else {
                        parsed
                    }
                }
                None => DEFAULT_CURSOR_ACP_ARGS
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect(),
            };
            let inherit_user_home = non_empty_env(env, "DISPATCH_CURSOR_ACP_INHERIT_HOME")
                .map(|raw| {
                    matches!(
                        raw.to_ascii_lowercase().as_str(),
                        "true" | "1" | "yes" | "on"
                    )
                })
                .unwrap_or(true);
            let cfg = AcpHarnessConfig {
                binary,
                args,
                inherit_user_home,
                handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
                ..AcpHarnessConfig::default()
            };
            match AcpChatProvider::cursor_local(cfg) {
                Ok(mut provider) => {
                    if let Some(bin) = non_empty_env(env, "DISPATCH_MCP_BIN") {
                        provider = provider.with_mcp_bin(bin);
                    }
                    reg.register(Arc::new(provider));
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "ignoring invalid Cursor Local ACP chat provider configuration"
                    );
                }
            }
        }

        let agy_enabled = env
            .get("DISPATCH_ANTIGRAVITY_CHAT_ENABLED")
            .map(|v| {
                matches!(
                    v.trim().to_ascii_lowercase().as_str(),
                    "true" | "1" | "yes" | "on"
                )
            })
            .unwrap_or(false);
        if agy_enabled {
            let binary = non_empty_env(env, "DISPATCH_ANTIGRAVITY_BINARY")
                .or_else(|| non_empty_env(env, "DISPATCH_ANTIGRAVITY_ACP_BIN"))
                .or_else(|| non_empty_env(env, "DISPATCH_AI_CHAT_ACP_BIN"))
                .unwrap_or(DEFAULT_ACP_BINARY)
                .to_string();
            let args = match env
                .get("DISPATCH_ANTIGRAVITY_ARGS")
                .or_else(|| env.get("DISPATCH_ANTIGRAVITY_ACP_ARGS"))
                .or_else(|| env.get("DISPATCH_AI_CHAT_ACP_ARGS"))
            {
                Some(raw) => {
                    let parsed: Vec<String> = raw
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect();
                    if parsed.is_empty() {
                        DEFAULT_ACP_ARGS.iter().map(|s| (*s).to_string()).collect()
                    } else {
                        parsed
                    }
                }
                None => DEFAULT_ACP_ARGS.iter().map(|s| (*s).to_string()).collect(),
            };
            let inherit_user_home = non_empty_env(env, "DISPATCH_ANTIGRAVITY_ACP_INHERIT_HOME")
                .or_else(|| non_empty_env(env, "DISPATCH_ANTIGRAVITY_INHERIT_HOME"))
                .map(|raw| {
                    matches!(
                        raw.to_ascii_lowercase().as_str(),
                        "true" | "1" | "yes" | "on"
                    )
                })
                .unwrap_or(false);
            let cfg = AcpHarnessConfig {
                binary,
                args,
                inherit_user_home,
                handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
                ..AcpHarnessConfig::default()
            };
            match AntigravityChatProvider::new(cfg) {
                Ok(mut provider) => {
                    if let Some(bin) = non_empty_env(env, "DISPATCH_MCP_BIN") {
                        provider = provider.with_mcp_bin(bin);
                    }
                    reg.register(Arc::new(provider));
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "ignoring invalid Antigravity ACP chat provider configuration"
                    );
                }
            }
        }

        reg
    }

    /// Builds a registry from the current process environment.
    pub fn from_env() -> Self {
        let map: HashMap<String, String> = std::env::vars().collect();
        Self::from_env_map(&map)
    }

    /// Registers (or replaces) a base [`HarnessProvider`] for its declared [`RuntimeKind`].
    pub fn register(&mut self, provider: Arc<dyn HarnessProvider>) -> &mut Self {
        self.register_live(provider);
        self
    }

    /// Hot-reloads a base [`HarnessProvider`] in place without restarting the server.
    /// Drops any replaced provider outside the registry write lock.
    pub fn register_live(&self, provider: Arc<dyn HarnessProvider>) {
        let replaced = {
            let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
            guard.providers.insert(provider.runtime_kind(), provider)
        };
        drop(replaced);
    }

    /// Hot-reloads an organization-scoped [`HarnessProvider`] override, returning the previously
    /// installed org override (if any) so callers can perform async teardown if needed.
    pub fn set_org_provider(
        &self,
        org_id: &OrgId,
        provider: Arc<dyn HarnessProvider>,
    ) -> Option<Arc<dyn HarnessProvider>> {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        guard
            .org_providers
            .entry(org_id.clone())
            .or_default()
            .insert(provider.runtime_kind(), provider)
    }

    /// Removes an organization-scoped [`HarnessProvider`] override so the org falls back to the
    /// base/env-configured provider (or unconfigured default).
    pub fn clear_org_provider(
        &self,
        org_id: &OrgId,
        kind: RuntimeKind,
    ) -> Option<Arc<dyn HarnessProvider>> {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let removed = guard
            .org_providers
            .get_mut(org_id)
            .and_then(|map| map.remove(&kind));
        if guard
            .org_providers
            .get(org_id)
            .is_some_and(BTreeMap::is_empty)
        {
            guard.org_providers.remove(org_id);
        }
        removed
    }

    /// Looks up the base registered provider for `kind`.
    pub fn get(&self, kind: RuntimeKind) -> Option<Arc<dyn HarnessProvider>> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard.providers.get(&kind).cloned()
    }

    /// Looks up the effective provider for `(org_id, kind)`, checking org overrides before base
    /// env/default providers.
    pub fn get_for_org(
        &self,
        org_id: &OrgId,
        kind: RuntimeKind,
    ) -> Option<Arc<dyn HarnessProvider>> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard
            .org_providers
            .get(org_id)
            .and_then(|map| map.get(&kind))
            .or_else(|| guard.providers.get(&kind))
            .cloned()
    }

    /// Returns descriptors for all base registered providers in deterministic [`RuntimeKind`] order.
    pub fn list_descriptors(&self) -> Vec<HarnessProviderDescriptor> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard.providers.values().map(|p| p.descriptor()).collect()
    }

    /// Returns descriptors for all effective providers for `org_id` in deterministic
    /// [`RuntimeKind`] order.
    pub fn list_descriptors_for_org(&self, org_id: &OrgId) -> Vec<HarnessProviderDescriptor> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let mut merged = guard.providers.clone();
        if let Some(overrides) = guard.org_providers.get(org_id) {
            for (kind, provider) in overrides {
                merged.insert(*kind, Arc::clone(provider));
            }
        }
        merged.values().map(|p| p.descriptor()).collect()
    }

    /// Evicts any pooled live session state across all registered base and org-scoped providers
    /// for `(org_id, session_id)`.
    pub async fn evict_session(&self, org_id: &OrgId, session_id: &ChatSessionId) {
        let providers: Vec<Arc<dyn HarnessProvider>> = {
            let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
            let mut list: Vec<Arc<dyn HarnessProvider>> =
                guard.providers.values().cloned().collect();
            if let Some(overrides) = guard.org_providers.get(org_id) {
                list.extend(overrides.values().cloned());
            }
            list
        };
        for provider in providers {
            provider.evict_session(org_id, session_id).await;
        }
    }
}

/// Alias kept for clarity across runtime and owner modules.
pub type ChatProviderRegistry = HarnessProviderRegistry;

fn non_empty_env<'a>(env: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    env.get(key)
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Keys ignored when building or fingerprinting ACP `mcpServers[0].env` so credentials are
/// strictly controlled by Dispatch and ephemeral per-turn IDs (`DISPATCH_CHAT_TURN_ID`,
/// `DISPATCH_COMMS_TURN_ID`) never bust warm per-session MCP pooling.
fn is_acp_mcp_ignored_extra_env_key(key: &str) -> bool {
    key.eq_ignore_ascii_case("DISPATCH_MCP_BIN")
        || key.eq_ignore_ascii_case("DISPATCH_MCP_URL")
        || key.eq_ignore_ascii_case("DISPATCH_SERVER_URL")
        || key.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN")
        || key.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN_FILE")
        || key.eq_ignore_ascii_case("DISPATCH_CHAT_TURN_ID")
        || key.eq_ignore_ascii_case("DISPATCH_COMMS_TURN_ID")
}

fn fingerprint_mcp_bridge(mcp_bin: &str, bridge: Option<&McpBridgeConfig>) -> Option<[u8; 32]> {
    let bridge = bridge?;
    let mut hasher = Sha256::new();
    let resolved_bin = {
        let trimmed = mcp_bin.trim();
        if trimmed.is_empty() {
            "dispatch-mcp"
        } else {
            trimmed
        }
    };
    hasher.update((resolved_bin.len() as u64).to_le_bytes());
    hasher.update(resolved_bin.as_bytes());
    hasher.update((bridge.endpoint_url.len() as u64).to_le_bytes());
    hasher.update(bridge.endpoint_url.as_bytes());
    hasher.update([u8::from(bridge.comms_room_scoped)]);
    for (k, v) in &bridge.extra_env {
        if is_acp_mcp_ignored_extra_env_key(k) {
            continue;
        }
        hasher.update((k.len() as u64).to_le_bytes());
        hasher.update(k.as_bytes());
        hasher.update((v.len() as u64).to_le_bytes());
        hasher.update(v.as_bytes());
    }
    Some(hasher.finalize().into())
}

// ---------------------------------------------------------------------------
// 1. Persistent Streaming Antigravity ACP Chat Provider
// ---------------------------------------------------------------------------

type ActiveTurnKey = (ChatSessionId, ChatTurnId);
type ActiveCodexControls =
    Arc<StdMutex<HashMap<ActiveTurnKey, mpsc::UnboundedSender<CodexControlCmd>>>>;
type ActiveAcpSteers = Arc<StdMutex<HashMap<ActiveTurnKey, mpsc::UnboundedSender<AcpSteerCmd>>>>;
type ActiveWatchCancels = Arc<StdMutex<HashMap<ActiveTurnKey, watch::Sender<bool>>>>;
type ActiveReasonCancels = Arc<StdMutex<HashMap<ActiveTurnKey, watch::Sender<Option<String>>>>>;
type ActiveMockControls = Arc<StdMutex<HashMap<ActiveTurnKey, mpsc::UnboundedSender<MockControl>>>>;

struct AcpSteerCmd {
    guidance: String,
    ack: oneshot::Sender<Result<(), ChatProviderError>>,
}

impl AcpSteerCmd {
    /// Returns `true` when the caller has already dropped its ack receiver (e.g. caller timed out
    /// or disconnected) so stale steer commands are discarded instead of cancelling or reprompting
    /// an active turn.
    fn is_stale(&self) -> bool {
        self.ack.is_closed()
    }
}

struct AcpSteerState {
    pending: VecDeque<AcpSteerCmd>,
    rx: mpsc::UnboundedReceiver<AcpSteerCmd>,
}

impl AcpSteerState {
    fn new(rx: mpsc::UnboundedReceiver<AcpSteerCmd>) -> Self {
        Self {
            pending: VecDeque::new(),
            rx,
        }
    }

    fn drain_ready_into_pending(&mut self) {
        while let Ok(cmd) = self.rx.try_recv() {
            if !cmd.is_stale() {
                self.pending.push_back(cmd);
            }
        }
    }

    fn discard_stale_pending(&mut self) {
        self.pending.retain(|cmd| !cmd.is_stale());
    }

    fn reject_ready_with(&mut self, make_err: impl Fn() -> ChatProviderError) {
        while let Ok(cmd) = self.rx.try_recv() {
            if !cmd.is_stale() {
                let _ = cmd.ack.send(Err(make_err()));
            }
        }
    }

    fn fail_all(&mut self, make_err: impl Fn() -> ChatProviderError) {
        while let Some(cmd) = self.pending.pop_front() {
            if !cmd.is_stale() {
                let _ = cmd.ack.send(Err(make_err()));
            }
        }
        self.reject_ready_with(make_err);
    }

    fn close_with_err(&mut self, make_err: impl Fn() -> ChatProviderError) {
        self.rx.close();
        self.fail_all(make_err);
    }
}

impl Drop for AcpSteerState {
    fn drop(&mut self) {
        self.rx.close();
        self.fail_all(|| ChatProviderError::TurnNotRunning);
    }
}

/// Allowlist of ACP JSON-RPC error payloads that represent a cancelled `session/prompt` request
/// rather than a fatal auth, session, model, parameter, or rate-limit failure.
fn is_acp_prompt_cancelled_error(err_val: &Value) -> bool {
    let code = err_val.get("code").and_then(Value::as_i64);
    if code == Some(-32800) {
        return true;
    }
    // Never treat standard JSON-RPC protocol or parameter errors as cancellation.
    if matches!(code, Some(-32700 | -32600 | -32601 | -32602)) {
        return false;
    }
    let Some(raw_msg) = err_val.get("message").and_then(Value::as_str) else {
        return false;
    };
    let normalized = raw_msg
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .trim_end_matches(['.', '!', ':'])
        .to_ascii_lowercase();
    matches!(
        normalized.as_str(),
        "cancelled"
            | "canceled"
            | "request cancelled"
            | "request canceled"
            | "turn cancelled"
            | "turn canceled"
            | "prompt cancelled"
            | "prompt canceled"
            | "operation cancelled"
            | "operation canceled"
    )
}

struct MapEntryGuard<V> {
    map: Arc<StdMutex<HashMap<ActiveTurnKey, V>>>,
    key: ActiveTurnKey,
}

impl<V> Drop for MapEntryGuard<V> {
    fn drop(&mut self) {
        let mut guard = self.map.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&self.key);
    }
}

const ACP_CHAT_SAFE_INHERITED_ENV: &[&str] = &["PATH", "LANG", "LC_ALL", "TERM"];
const ACP_CHAT_OPT_IN_USER_HOME_ENV: &[&str] = &[
    "HOME",
    "USER",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_RUNTIME_DIR",
];
const ACP_CHAT_FORBIDDEN_EXTRA_ENV_EXACT: &[&str] = &["HOME", "TMPDIR", "USER"];
const ACP_CHAT_FORBIDDEN_EXTRA_ENV_PREFIXES: &[&str] = &["XDG_", "LD_", "DYLD_", "GIT_"];
const ACP_CHAT_FORBIDDEN_ENV_SUBSTRINGS: &[&str] = &[
    "TOKEN",
    "SECRET",
    "KEY",
    "PASS",
    "CREDENTIAL",
    "AUTH",
    "COOKIE",
    "DATABASE_URL",
    "LINEAR_",
    "GITHUB_",
    "OIDC_",
    "OBJECT_STORE_",
    "DISPATCH_WORKER_",
];
const ACP_CHAT_STDIN_QUEUE_CAP: usize = 32;
const ACP_CHAT_STDOUT_CHANNEL_CAP: usize = 128;
const ACP_CHAT_STDERR_DIAG_BYTES: usize = 4096;
const ACP_CHAT_TERM_GRACE: Duration = Duration::from_millis(150);
const ACP_CHAT_KILL_REAP_TIMEOUT: Duration = Duration::from_secs(2);
const ACP_CHAT_KILL_REAP_POLL: Duration = Duration::from_millis(20);
const MAX_PAUSED_BUFFERED_FRAMES: usize = 512;
const MAX_PAUSED_BUFFERED_BYTES: usize = 2 * 1024 * 1024;

fn is_acp_chat_env_key_allowed(key: &str) -> bool {
    let upper = key.trim().to_ascii_uppercase();
    if upper.is_empty() || upper.contains('=') {
        return false;
    }
    if ACP_CHAT_FORBIDDEN_EXTRA_ENV_EXACT
        .iter()
        .any(|exact| upper == *exact)
    {
        return false;
    }
    if ACP_CHAT_FORBIDDEN_EXTRA_ENV_PREFIXES
        .iter()
        .any(|prefix| upper.starts_with(prefix))
    {
        return false;
    }
    !ACP_CHAT_FORBIDDEN_ENV_SUBSTRINGS
        .iter()
        .any(|forbidden| upper.contains(forbidden))
}

fn generate_acp_sandbox_nonce() -> String {
    let mut bytes = [0u8; 12];
    rand::rng().fill_bytes(&mut bytes);
    let mut out = String::with_capacity(24);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn create_acp_restricted_dir(path: &Path) -> Result<(), ChatProviderError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .map_err(|err| ChatProviderError::Unavailable {
                reason: format!("failed to establish isolated 0700 ACP chat directory: {err}"),
                retryable: false,
            })
    }
    #[cfg(not(unix))]
    {
        std::fs::DirBuilder::new()
            .create(path)
            .map_err(|err| ChatProviderError::Unavailable {
                reason: format!("failed to establish isolated ACP chat directory: {err}"),
                retryable: false,
            })
    }
}

fn resolve_acp_abs_path(path: &Path) -> Result<PathBuf, ChatProviderError> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(std::env::current_dir()
            .map_err(|err| ChatProviderError::Unavailable {
                reason: format!("failed resolving relative ACP working directory: {err}"),
                retryable: false,
            })?
            .join(path))
    }
}

fn signal_acp_process_group(pgid: u32, signal: &'static str) -> Option<bool> {
    signal_process_group(pgid, signal)
}

struct AcpChatSandboxDir {
    root: PathBuf,
    work: PathBuf,
    home: PathBuf,
    xdg_config: PathBuf,
    xdg_cache: PathBuf,
    tmp: PathBuf,
}

impl AcpChatSandboxDir {
    fn create() -> Result<Self, ChatProviderError> {
        let base_tmp = resolve_acp_abs_path(&std::env::temp_dir())?;
        let root = base_tmp.join(format!(
            "dispatch-acp-chat-{}",
            generate_acp_sandbox_nonce()
        ));
        create_acp_restricted_dir(&root)?;
        let work = root.join("work");
        let home = root.join("home");
        let xdg_config = root.join("xdg-config");
        let xdg_cache = root.join("xdg-cache");
        let tmp = root.join("tmp");
        for dir in [&work, &home, &xdg_config, &xdg_cache, &tmp] {
            if let Err(err) = create_acp_restricted_dir(dir) {
                let _ = std::fs::remove_dir_all(&root);
                return Err(err);
            }
        }
        Ok(Self {
            root,
            work,
            home,
            xdg_config,
            xdg_cache,
            tmp,
        })
    }
}

impl Drop for AcpChatSandboxDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// Bidirectional NDJSON JSON-RPC 2.0 connection to a live ACP v1 stdio agent process (or an
/// in-process mock transport in unit/integration tests).
#[async_trait]
pub trait AcpChatConnection: Send {
    /// Sends a single JSON-RPC 2.0 frame to the ACP agent without blocking executor threads.
    async fn send_frame(&mut self, frame: Value) -> Result<(), ChatProviderError>;

    /// Receives the next JSON-RPC 2.0 frame from the ACP agent, or `None` on stdout EOF.
    async fn recv_frame(&mut self) -> Result<Option<Value>, ChatProviderError>;

    /// Non-blockingly drains any stale queued frames left over from a prior turn before starting a
    /// new prompt on a reused live connection.
    fn drain_stale_frames(&mut self) {}

    /// Returns `true` when the underlying child process/transport is still alive and healthy.
    fn is_alive(&self) -> bool;

    /// Returns `true` when the underlying ACP subprocess is confined by an OS-level
    /// workspace-write sandbox (e.g. Linux Landlock LSM) enforced by the kernel for
    /// the entire process tree.
    fn os_sandbox_active(&self) -> bool {
        false
    }

    /// Idempotently shuts down and reaps the underlying process group (also guaranteed on Drop).
    async fn terminate(&mut self);
}

/// Pluggable transport factory spawning persistent [`AcpChatConnection`] instances for
/// [`AntigravityChatProvider`].
#[async_trait]
pub trait AcpChatTransport: Send + Sync {
    /// Spawns a new ACP v1 stdio connection rooted at `working_directory` (or a fresh ephemeral
    /// `0700` directory when `working_directory` is `None`), returning `(connection, resolved_cwd)`.
    /// When `isolate_git_config` is `true`, host Git configuration (`GIT_CONFIG_GLOBAL`,
    /// `GIT_CONFIG_SYSTEM`, `GIT_PAGER`) is neutralized for `/comms` read-only inspection safety.
    async fn connect(
        &self,
        working_directory: Option<&Path>,
        isolate_git_config: bool,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError>;

    /// Spawns a new ACP v1 stdio connection with the requested [`AcpOsSandboxMode`].
    async fn connect_with_sandbox(
        &self,
        working_directory: Option<&Path>,
        isolate_git_config: bool,
        sandbox_mode: AcpOsSandboxMode,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
        let _ = sandbox_mode;
        self.connect(working_directory, isolate_git_config).await
    }
}

struct StdAcpProcessGuardInner {
    pgid: u32,
    child: StdMutex<Child>,
    stdin_tx: StdMutex<Option<std::sync::mpsc::SyncSender<String>>>,
    torn_down: AtomicBool,
    _sandbox: AcpChatSandboxDir,
}

impl StdAcpProcessGuardInner {
    fn is_alive(&self) -> bool {
        if self.torn_down.load(Ordering::SeqCst) {
            return false;
        }
        let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
        matches!(child.try_wait(), Ok(None))
    }

    fn teardown_blocking(&self) {
        if self.torn_down.swap(true, Ordering::SeqCst) {
            return;
        }
        // Close stdin first so cooperative ACP servers exit cleanly on EOF.
        *self.stdin_tx.lock().unwrap_or_else(|e| e.into_inner()) = None;

        let check_gone = || -> bool {
            let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
            let leader_reaped = matches!(child.try_wait(), Ok(Some(_)));
            #[cfg(unix)]
            let group_gone = signal_acp_process_group(self.pgid, "0") == Some(false);
            #[cfg(not(unix))]
            let group_gone = true;
            leader_reaped && group_gone
        };

        if check_gone() {
            return;
        }

        let _ = signal_acp_process_group(self.pgid, "TERM");
        let term_deadline = Instant::now() + ACP_CHAT_TERM_GRACE;
        while Instant::now() < term_deadline {
            if check_gone() {
                return;
            }
            std::thread::sleep(ACP_CHAT_KILL_REAP_POLL);
        }

        let _ = signal_acp_process_group(self.pgid, "KILL");
        {
            let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
            let _ = child.kill();
        }
        let kill_deadline = Instant::now() + ACP_CHAT_KILL_REAP_TIMEOUT;
        while Instant::now() < kill_deadline {
            if check_gone() {
                return;
            }
            let _ = signal_acp_process_group(self.pgid, "KILL");
            std::thread::sleep(ACP_CHAT_KILL_REAP_POLL);
        }
        let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
        let _ = child.try_wait();
    }
}

struct StdAcpProcessGuard {
    inner: Option<Arc<StdAcpProcessGuardInner>>,
}

impl Drop for StdAcpProcessGuard {
    fn drop(&mut self) {
        let Some(inner) = self.inner.take() else {
            return;
        };
        if inner.torn_down.load(Ordering::SeqCst) {
            return;
        }
        // Close stdin immediately without blocking, then offload the blocking process-group reap
        // and sandbox cleanup onto a dedicated OS thread so Drop never stalls Tokio worker threads.
        *inner.stdin_tx.lock().unwrap_or_else(|e| e.into_inner()) = None;
        let fallback_inner = Arc::clone(&inner);
        let spawned = std::thread::Builder::new()
            .name("dispatch-acp-chat-reap".to_string())
            .spawn(move || {
                inner.teardown_blocking();
            });
        if spawned.is_err() {
            // Fallback only if OS refuses to spawn a cleanup thread.
            fallback_inner.teardown_blocking();
        }
    }
}

struct StdAcpChatConnection {
    diagnostic_label: &'static str,
    guard: StdAcpProcessGuard,
    stdout_rx: mpsc::Receiver<Value>,
    stderr_tail: Arc<StdMutex<Vec<u8>>>,
    os_sandbox_active: bool,
}

impl StdAcpChatConnection {
    fn stderr_snippet(&self) -> String {
        let bytes = self
            .stderr_tail
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if bytes.is_empty() {
            return String::new();
        }
        let raw = String::from_utf8_lossy(&bytes);
        sanitize_provider_text(raw.trim(), &[])
            .chars()
            .take(256)
            .collect()
    }
}

#[async_trait]
impl AcpChatConnection for StdAcpChatConnection {
    async fn send_frame(&mut self, frame: Value) -> Result<(), ChatProviderError> {
        let Some(inner) = self.guard.inner.as_ref() else {
            return Err(ChatProviderError::Unavailable {
                reason: format!("{} ACP process already terminated", self.diagnostic_label),
                retryable: true,
            });
        };
        let serialized = frame.to_string();
        let guard = inner.stdin_tx.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ref tx) = *guard else {
            return Err(ChatProviderError::Unavailable {
                reason: format!("{} ACP stdin is closed", self.diagnostic_label),
                retryable: true,
            });
        };
        match tx.try_send(serialized) {
            Ok(()) => Ok(()),
            Err(std::sync::mpsc::TrySendError::Full(_)) => Err(ChatProviderError::Unavailable {
                reason: format!("{} ACP stdin queue is full", self.diagnostic_label),
                retryable: true,
            }),
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                Err(ChatProviderError::Unavailable {
                    reason: format!("{} ACP stdin writer disconnected", self.diagnostic_label),
                    retryable: true,
                })
            }
        }
    }

    async fn recv_frame(&mut self) -> Result<Option<Value>, ChatProviderError> {
        match self.stdout_rx.recv().await {
            Some(val) => Ok(Some(val)),
            None => {
                let snippet = self.stderr_snippet();
                if !snippet.is_empty() && !self.is_alive() {
                    tracing::debug!(
                        provider = self.diagnostic_label,
                        stderr = %snippet,
                        "ACP stdout closed with stderr"
                    );
                }
                Ok(None)
            }
        }
    }

    fn drain_stale_frames(&mut self) {
        while self.stdout_rx.try_recv().is_ok() {}
    }

    fn is_alive(&self) -> bool {
        self.guard.inner.as_ref().is_some_and(|i| i.is_alive())
    }

    fn os_sandbox_active(&self) -> bool {
        self.os_sandbox_active
    }

    async fn terminate(&mut self) {
        if let Some(inner) = self.guard.inner.as_ref().cloned() {
            let _ = tokio::task::spawn_blocking(move || inner.teardown_blocking()).await;
        }
    }
}

/// Production [`AcpChatTransport`] spawning an official ACP binary (`agy acp --stdio` or
/// `cursor-agent acp`) in an isolated process group with strict environment hygiene and RAII
/// cleanup.
#[derive(Debug, Clone)]
pub struct StdAcpChatTransport {
    config: AcpHarnessConfig,
    diagnostic_label: &'static str,
}

impl StdAcpChatTransport {
    pub fn new(config: AcpHarnessConfig) -> Self {
        Self::with_diagnostic_label(config, "antigravity")
    }

    pub fn with_diagnostic_label(config: AcpHarnessConfig, diagnostic_label: &'static str) -> Self {
        Self {
            config,
            diagnostic_label,
        }
    }
}

#[async_trait]
impl AcpChatTransport for StdAcpChatTransport {
    async fn connect(
        &self,
        working_directory: Option<&Path>,
        isolate_git_config: bool,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
        self.connect_with_sandbox(
            working_directory,
            isolate_git_config,
            AcpOsSandboxMode::WorkspaceWrite,
        )
        .await
    }

    async fn connect_with_sandbox(
        &self,
        working_directory: Option<&Path>,
        isolate_git_config: bool,
        sandbox_mode: AcpOsSandboxMode,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
        let config = self.config.clone();
        let diagnostic_label = self.diagnostic_label;
        let explicit_wd = working_directory.map(Path::to_path_buf);

        tokio::task::spawn_blocking(
            move || -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
                let sandbox = AcpChatSandboxDir::create()?;
                // Resolve strictly from `explicit_wd` so PlanReadOnly and unbound sessions always
                // execute inside the fresh ephemeral `0700` sandbox directory even when
                // `AcpHarnessConfig.working_directory` is configured.
                let cwd_path = match explicit_wd.as_deref() {
                    Some(explicit) => resolve_acp_abs_path(explicit)?,
                    None => std::fs::canonicalize(&sandbox.work)
                        .unwrap_or_else(|_| sandbox.work.clone()),
                };

                let mut cmd = Command::new(&config.binary);
                cmd.args(&config.args)
                    .env_clear()
                    .current_dir(&cwd_path)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped());

                for allowed in ACP_CHAT_SAFE_INHERITED_ENV {
                    if *allowed == "PATH" {
                        if let Some(val) = super::sanitized_absolute_path_env() {
                            cmd.env(allowed, val);
                        }
                    } else if let Some(val) = std::env::var_os(allowed) {
                        cmd.env(allowed, val);
                    }
                }
                let mut isolated_home_abs: Option<PathBuf> = None;
                if config.inherit_user_home {
                    for allowed in ACP_CHAT_OPT_IN_USER_HOME_ENV {
                        if let Some(val) = std::env::var_os(allowed) {
                            cmd.env(allowed, val);
                        }
                    }
                    cmd.env("TMPDIR", &sandbox.tmp);
                } else if let Some(ref isolated_home) = config.isolated_home_dir {
                    let abs_home = resolve_acp_abs_path(isolated_home)?;
                    let iso_config = abs_home.join("config");
                    let iso_cache = abs_home.join("cache");
                    for dir in [&abs_home, &iso_config, &iso_cache] {
                        ensure_persistent_restricted_dir(dir).map_err(|err| {
                            ChatProviderError::Unavailable {
                                reason: format!(
                                    "failed preparing {diagnostic_label} isolated directory `{}`: {err}",
                                    dir.display()
                                ),
                                retryable: false,
                            }
                        })?;
                    }
                    cmd.env("HOME", &abs_home);
                    cmd.env("XDG_CONFIG_HOME", &iso_config);
                    cmd.env("XDG_CACHE_HOME", &iso_cache);
                    cmd.env("TMPDIR", &sandbox.tmp);
                    isolated_home_abs = Some(abs_home);
                } else {
                    cmd.env("HOME", &sandbox.home);
                    cmd.env("XDG_CONFIG_HOME", &sandbox.xdg_config);
                    cmd.env("XDG_CACHE_HOME", &sandbox.xdg_cache);
                    cmd.env("TMPDIR", &sandbox.tmp);
                }
                for extra_key in &config.extra_env_allowlist {
                    let trimmed = extra_key.trim();
                    if is_acp_chat_env_key_allowed(trimmed)
                        && let Some(val) = std::env::var_os(trimmed)
                    {
                        cmd.env(trimmed, val);
                    }
                }
                if isolate_git_config {
                    // Prevent host `/etc/gitconfig` and `~/.gitconfig` from injecting external
                    // helpers (`fsmonitor`, `pager`, `diff.external`, `textconv`, `gpg.program`)
                    // into read-only git commands executed by the ACP harness during `/comms`
                    // turns, and neutralize `BASH_ENV` so non-interactive `bash -c` cannot source
                    // arbitrary scripts, while keeping personal `/chat` git config intact.
                    cmd.env("GIT_CONFIG_GLOBAL", "/dev/null");
                    cmd.env("GIT_CONFIG_SYSTEM", "/dev/null");
                    cmd.env("GIT_PAGER", "cat");
                    cmd.env("BASH_ENV", "/dev/null");
                }

                #[cfg(unix)]
                {
                    use std::os::unix::process::CommandExt as _;
                    cmd.process_group(0);
                }

                // Prepare kernel-enforced workspace-write confinement (Linux Landlock LSM) when
                // requested and not inheriting the user's real `$HOME`. Intentionally do NOT
                // grant write access to any external `.git` worktree pointer target read from an
                // untrusted `.git` file.
                #[cfg(target_os = "linux")]
                let prepared_landlock = if sandbox_mode == AcpOsSandboxMode::WorkspaceWrite
                    && !config.inherit_user_home
                {
                    let mut writable_dirs = vec![cwd_path.clone(), sandbox.tmp.clone()];
                    if let Some(ref abs_home) = isolated_home_abs {
                        writable_dirs.push(abs_home.clone());
                    } else {
                        writable_dirs.push(sandbox.home.clone());
                        writable_dirs.push(sandbox.xdg_config.clone());
                        writable_dirs.push(sandbox.xdg_cache.clone());
                    }
                    match super::os_sandbox::prepare_linux_landlock_workspace_sandbox(
                        &writable_dirs,
                    ) {
                        Ok(Some(prepared)) => {
                            let abi_version = prepared.abi_version();
                            prepared.apply_to_command(&mut cmd);
                            Some((prepared, abi_version))
                        }
                        Ok(None) => {
                            tracing::warn!(
                                provider = diagnostic_label,
                                "Linux Landlock LSM unavailable on running kernel; spawning ACP subprocess without OS sandbox (failing closed to static verifier)"
                            );
                            None
                        }
                        Err(err) => {
                            return Err(ChatProviderError::Unavailable {
                                reason: format!(
                                    "failed preparing {diagnostic_label} Linux Landlock workspace sandbox: {err}"
                                ),
                                retryable: false,
                            });
                        }
                    }
                } else {
                    None
                };

                #[cfg(not(target_os = "linux"))]
                let _ = (&sandbox_mode, &isolated_home_abs);

                let mut child = cmd.spawn().map_err(|err| {
                    let retryable = !matches!(
                        err.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
                    );
                    ChatProviderError::Unavailable {
                        reason: sanitize_provider_text(
                            &format!("failed to spawn ACP binary `{}`: {err}", config.binary),
                            &[],
                        ),
                        retryable,
                    }
                })?;

                #[cfg(target_os = "linux")]
                let os_sandbox_active = match prepared_landlock {
                    Some((prepared, abi_version)) => {
                        drop(prepared);
                        tracing::debug!(
                            provider = diagnostic_label,
                            abi_version,
                            cwd = %cwd_path.display(),
                            "applied Linux Landlock workspace sandbox to ACP subprocess"
                        );
                        true
                    }
                    None => false,
                };
                #[cfg(not(target_os = "linux"))]
                let os_sandbox_active = false;

                let pgid = child.id();
                let kill_unmanaged_child = |child: &mut Child, pgid: u32| {
                    let _ = signal_acp_process_group(pgid, "KILL");
                    let _ = child.kill();
                    let _ = child.wait();
                };

                let Some(stdin) = child.stdin.take() else {
                    kill_unmanaged_child(&mut child, pgid);
                    return Err(ChatProviderError::Unavailable {
                        reason: "ACP subprocess stdin pipe unavailable".to_string(),
                        retryable: true,
                    });
                };
                let Some(stdout) = child.stdout.take() else {
                    kill_unmanaged_child(&mut child, pgid);
                    return Err(ChatProviderError::Unavailable {
                        reason: "ACP subprocess stdout pipe unavailable".to_string(),
                        retryable: true,
                    });
                };
                let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
                if let Some(mut stderr) = child.stderr.take() {
                    let tail = Arc::clone(&stderr_tail);
                    if let Err(err) = std::thread::Builder::new()
                        .name("dispatch-acp-chat-stderr".to_string())
                        .spawn(move || {
                            let mut scratch = [0u8; 2048];
                            while let Ok(n) = stderr.read(&mut scratch) {
                                if n == 0 {
                                    break;
                                }
                                let mut buf = tail.lock().unwrap_or_else(|e| e.into_inner());
                                let remaining =
                                    ACP_CHAT_STDERR_DIAG_BYTES.saturating_sub(buf.len());
                                if remaining > 0 {
                                    buf.extend_from_slice(&scratch[..n.min(remaining)]);
                                }
                            }
                        })
                    {
                        kill_unmanaged_child(&mut child, pgid);
                        return Err(ChatProviderError::Unavailable {
                            reason: format!("failed to spawn ACP stderr reader thread: {err}"),
                            retryable: true,
                        });
                    }
                }

                let (stdin_tx, stdin_rx) =
                    std::sync::mpsc::sync_channel::<String>(ACP_CHAT_STDIN_QUEUE_CAP);
                if let Err(err) = std::thread::Builder::new()
                    .name("dispatch-acp-chat-stdin".to_string())
                    .spawn(move || {
                        let mut stdin = stdin;
                        while let Ok(line) = stdin_rx.recv() {
                            if writeln!(stdin, "{line}").is_err() || stdin.flush().is_err() {
                                break;
                            }
                        }
                    })
                {
                    kill_unmanaged_child(&mut child, pgid);
                    return Err(ChatProviderError::Unavailable {
                        reason: format!("failed to spawn ACP stdin writer thread: {err}"),
                        retryable: true,
                    });
                }

                let (stdout_tx, stdout_rx) = mpsc::channel::<Value>(ACP_CHAT_STDOUT_CHANNEL_CAP);
                if let Err(err) = std::thread::Builder::new()
                    .name("dispatch-acp-chat-stdout".to_string())
                    .spawn(move || {
                        let mut reader = BufReader::with_capacity(4096, stdout);
                        let mut line_buf = Vec::with_capacity(1024);
                        let mut discarding_oversized = false;
                        loop {
                            let available = match reader.fill_buf() {
                                Ok([]) | Err(_) => break,
                                Ok(chunk) => chunk,
                            };
                            let consumed =
                                if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
                                    let segment = &available[..nl_pos];
                                    if !discarding_oversized
                                        && line_buf.len().saturating_add(segment.len())
                                            <= DEFAULT_MAX_RESPONSE_BYTES
                                    {
                                        line_buf.extend_from_slice(segment);
                                        if let Ok(line) = std::str::from_utf8(&line_buf)
                                            && let Ok(parsed) =
                                                serde_json::from_str::<Value>(line.trim())
                                            && stdout_tx.blocking_send(parsed).is_err()
                                        {
                                            break;
                                        }
                                    }
                                    line_buf.clear();
                                    discarding_oversized = false;
                                    nl_pos + 1
                                } else {
                                    if !discarding_oversized {
                                        if line_buf.len().saturating_add(available.len())
                                            <= DEFAULT_MAX_RESPONSE_BYTES
                                        {
                                            line_buf.extend_from_slice(available);
                                        } else {
                                            line_buf.clear();
                                            discarding_oversized = true;
                                        }
                                    }
                                    available.len()
                                };
                            reader.consume(consumed);
                        }
                    })
                {
                    kill_unmanaged_child(&mut child, pgid);
                    return Err(ChatProviderError::Unavailable {
                        reason: format!("failed to spawn ACP stdout reader thread: {err}"),
                        retryable: true,
                    });
                }

                let guard = StdAcpProcessGuard {
                    inner: Some(Arc::new(StdAcpProcessGuardInner {
                        pgid,
                        child: StdMutex::new(child),
                        stdin_tx: StdMutex::new(Some(stdin_tx)),
                        torn_down: AtomicBool::new(false),
                        _sandbox: sandbox,
                    })),
                };
                let conn = StdAcpChatConnection {
                    diagnostic_label,
                    guard,
                    stdout_rx,
                    stderr_tail,
                    os_sandbox_active,
                };
                Ok((Box::new(conn), cwd_path))
            },
        )
        .await
        .map_err(|_| ChatProviderError::Unavailable {
            reason: format!("{diagnostic_label} ACP connect task panicked"),
            retryable: true,
        })?
    }
}

const DEFAULT_MAX_LIVE_ACP_SESSIONS: usize = 16;
const DEFAULT_LIVE_ACP_SESSION_IDLE_TTL: Duration = Duration::from_secs(180);

/// Owner-restricted (`0700` dir / `0600` file) per-session token file backing warm pooled
/// MCP-attached ACP sessions.
///
/// The token file is atomically populated before each turn begins and atomically wiped to 0 bytes
/// on every turn exit path so idle pooled `dispatch-mcp` processes fail closed without valid
/// credentials on disk. Dropping this handle wipes and removes the entire private directory.
struct AcpMcpTokenFile {
    dir: tempfile::TempDir,
    path: PathBuf,
    path_str: String,
}

impl fmt::Debug for AcpMcpTokenFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcpMcpTokenFile")
            .field("path", &self.path)
            .finish()
    }
}

impl AcpMcpTokenFile {
    fn create() -> Result<Self, ChatProviderError> {
        let base_tmp = resolve_acp_abs_path(&std::env::temp_dir())?;
        let dir = tempfile::Builder::new()
            .prefix("dispatch-acp-mcp-")
            .tempdir_in(&base_tmp)
            .map_err(|err| ChatProviderError::Unavailable {
                reason: format!("failed to establish isolated ACP MCP token directory: {err}"),
                retryable: false,
            })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).map_err(
                |err| ChatProviderError::Unavailable {
                    reason: format!("failed to secure 0700 ACP MCP token directory: {err}"),
                    retryable: false,
                },
            )?;
            let meta = std::fs::symlink_metadata(dir.path()).map_err(|err| {
                ChatProviderError::Unavailable {
                    reason: format!("failed to verify ACP MCP token directory: {err}"),
                    retryable: false,
                }
            })?;
            if !meta.file_type().is_dir() || (meta.permissions().mode() & 0o777) != 0o700 {
                return Err(ChatProviderError::Unavailable {
                    reason: "ACP MCP token directory failed 0700 permission verification"
                        .to_string(),
                    retryable: false,
                });
            }
        }
        let path = dir.path().join("worker-token");
        let Some(path_str) = path.to_str().map(str::to_string) else {
            return Err(ChatProviderError::Unavailable {
                reason: "ACP MCP token file path is not valid UTF-8".to_string(),
                retryable: false,
            });
        };
        Ok(Self {
            dir,
            path,
            path_str,
        })
    }

    fn path_str(&self) -> &str {
        &self.path_str
    }

    fn atomic_replace_bytes_io(&self, bytes: &[u8]) -> std::io::Result<()> {
        let tmp_path = self
            .dir
            .path()
            .join(format!("worker-token.tmp-{}", generate_acp_sandbox_nonce()));
        let write_result: std::io::Result<()> = (|| {
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt as _;
                opts.mode(0o600);
            }
            let mut file = opts.open(&tmp_path)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
            }
            file.write_all(bytes)?;
            file.flush()?;
            drop(file);
            std::fs::rename(&tmp_path, &self.path)?;
            Ok(())
        })();
        if write_result.is_err() {
            let _ = std::fs::remove_file(&tmp_path);
        }
        write_result
    }

    fn write_token(&self, token: &str) -> Result<(), ChatProviderError> {
        self.atomic_replace_bytes_io(token.as_bytes())
            .map_err(|err| ChatProviderError::Unavailable {
                reason: format!("failed to update ACP MCP token file: {err}"),
                retryable: false,
            })
    }

    /// Atomically replaces the token file with 0 bytes, falling back to `remove_file` if atomic
    /// replacement fails. Succeeds ONLY if the token file is guaranteed empty or absent on disk.
    fn clear(&self) -> Result<(), std::io::Error> {
        match self.atomic_replace_bytes_io(b"") {
            Ok(()) => Ok(()),
            Err(_replace_err) => match std::fs::remove_file(&self.path) {
                Ok(()) => Ok(()),
                Err(rm_err) if rm_err.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(rm_err) => Err(rm_err),
            },
        }
    }
}

impl Drop for AcpMcpTokenFile {
    fn drop(&mut self) {
        let _ = self.clear();
        let _ = std::fs::remove_file(&self.path);
    }
}

/// RAII guard guaranteeing [`AcpMcpTokenFile::clear`] executes on every turn exit path
/// (completion, error, timeout, interrupt, steer failure, or drop/panic).
struct ActiveAcpMcpTokenGuard {
    token_file: Option<Arc<AcpMcpTokenFile>>,
}

impl ActiveAcpMcpTokenGuard {
    fn arm(token_file: Arc<AcpMcpTokenFile>, token: &str) -> Result<Self, ChatProviderError> {
        token_file.write_token(token)?;
        Ok(Self {
            token_file: Some(token_file),
        })
    }

    /// Clears the token file and disarms the guard so [`Drop`] does not double-clear.
    fn clear_and_disarm(mut self) -> Result<(), std::io::Error> {
        if let Some(tf) = self.token_file.take() {
            tf.clear()?;
        }
        Ok(())
    }
}

impl Drop for ActiveAcpMcpTokenGuard {
    fn drop(&mut self) {
        if let Some(tf) = self.token_file.take() {
            let _ = tf.clear();
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct McpCapabilityCacheKey {
    canonical_path: PathBuf,
    modified: Option<std::time::SystemTime>,
    len: u64,
}

fn resolve_mcp_executable_path(mcp_bin: &str) -> Option<PathBuf> {
    let trimmed = mcp_bin.trim();
    let bin = if trimmed.is_empty() {
        "dispatch-mcp"
    } else {
        trimmed
    };
    let path = Path::new(bin);
    if path.components().count() > 1 {
        return path.is_file().then(|| path.to_path_buf());
    }
    let path_var = super::sanitized_absolute_path_env()?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(bin);
        if candidate.is_file() {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                if std::fs::metadata(&candidate)
                    .map(|m| (m.permissions().mode() & 0o111) != 0)
                    .unwrap_or(false)
                {
                    return Some(candidate);
                }
            }
            #[cfg(not(unix))]
            {
                return Some(candidate);
            }
        }
    }
    None
}

fn probe_mcp_dynamic_token_file_blocking(mcp_bin: &str) -> bool {
    use std::sync::OnceLock;
    static CACHE: OnceLock<StdMutex<HashMap<McpCapabilityCacheKey, bool>>> = OnceLock::new();

    let resolved_bin = {
        let trimmed = mcp_bin.trim();
        if trimmed.is_empty() {
            "dispatch-mcp"
        } else {
            trimmed
        }
    };
    let resolved_path = resolve_mcp_executable_path(resolved_bin);
    let cache_key = resolved_path.as_ref().and_then(|path| {
        let meta = std::fs::metadata(path).ok()?;
        if !meta.is_file() {
            return None;
        }
        let canonical_path = std::fs::canonicalize(path).unwrap_or_else(|_| path.clone());
        Some(McpCapabilityCacheKey {
            canonical_path,
            modified: meta.modified().ok(),
            len: meta.len(),
        })
    });

    if let Some(ref key) = cache_key {
        let map = CACHE
            .get_or_init(|| StdMutex::new(HashMap::new()))
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(&cached) = map.get(key) {
            return cached;
        }
    }

    let exec_target = resolved_path
        .as_deref()
        .unwrap_or_else(|| Path::new(resolved_bin));
    let mut cmd = Command::new(exec_target);
    cmd.arg("--print-capabilities")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .env_clear();
    if let Some(path_env) = super::sanitized_absolute_path_env() {
        cmd.env("PATH", path_env);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        cmd.process_group(0);
    }

    let (supported, deterministic) = match cmd.spawn() {
        Ok(mut child) => {
            let pgid = child.id();
            let stdout_rx = child.stdout.take().map(|stdout| {
                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                std::thread::spawn(move || {
                    let mut buf = Vec::new();
                    let _ = stdout.take(4096).read_to_end(&mut buf);
                    let _ = tx.send(buf);
                });
                rx
            });
            let deadline = Instant::now() + Duration::from_secs(2);
            let exit_status = loop {
                match child.try_wait() {
                    Ok(Some(status)) => break Some(status),
                    Ok(None) => {
                        if Instant::now() >= deadline {
                            let _ = signal_acp_process_group(pgid, "KILL");
                            let _ = child.kill();
                            let _ = child.wait();
                            break None;
                        }
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => {
                        let _ = signal_acp_process_group(pgid, "KILL");
                        let _ = child.kill();
                        let _ = child.wait();
                        break None;
                    }
                }
            };
            match exit_status {
                Some(status) if status.success() => match stdout_rx {
                    Some(rx) => {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        let read_result = match rx
                            .recv_timeout(remaining.min(Duration::from_millis(50)))
                        {
                            Ok(buf) => Ok(buf),
                            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                                Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
                            }
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                                // A descendant process is still holding stdout open after
                                // the child exited; kill the process group so EOF arrives.
                                let _ = signal_acp_process_group(pgid, "KILL");
                                let remaining_after_kill =
                                    deadline.saturating_duration_since(Instant::now());
                                rx.recv_timeout(remaining_after_kill.max(Duration::from_millis(50)))
                            }
                        };
                        match read_result {
                            Ok(stdout_buf) => {
                                let ok = serde_json::from_slice::<Value>(&stdout_buf)
                                    .ok()
                                    .and_then(|v| {
                                        v.get("dynamic_token_file").and_then(Value::as_bool)
                                    })
                                    .unwrap_or(false);
                                (ok, true)
                            }
                            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => (false, true),
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => (false, false),
                        }
                    }
                    None => (false, true),
                },
                Some(_) => {
                    if let Some(rx) = stdout_rx {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if matches!(
                            rx.recv_timeout(remaining.min(Duration::from_millis(50))),
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                        ) {
                            let _ = signal_acp_process_group(pgid, "KILL");
                            let remaining_after_kill =
                                deadline.saturating_duration_since(Instant::now());
                            let _ = rx
                                .recv_timeout(remaining_after_kill.max(Duration::from_millis(50)));
                        }
                    }
                    (false, true)
                }
                None => (false, false),
            }
        }
        Err(_) => (false, false),
    };

    if deterministic && let Some(key) = cache_key {
        let mut map = CACHE
            .get_or_init(|| StdMutex::new(HashMap::new()))
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if map.len() >= 64 {
            map.clear();
        }
        map.insert(key, supported);
    }

    supported
}

async fn probe_mcp_dynamic_token_file(mcp_bin: &str) -> bool {
    let bin = mcp_bin.to_string();
    tokio::task::spawn_blocking(move || probe_mcp_dynamic_token_file_blocking(&bin))
        .await
        .unwrap_or(false)
}

struct LiveAcpSession {
    conn: Box<dyn AcpChatConnection>,
    mcp_token_file: Option<Arc<AcpMcpTokenFile>>,
    acp_session_id: String,
    handle_cwd: Option<String>,
    resolved_cwd: String,
    has_mcp: bool,
    autonomy: ChatAutonomyMode,
    mcp_fingerprint: Option<[u8; 32]>,
    requested_model: Option<String>,
    active_model: Option<String>,
    supports_model_config_option: bool,
    active_mode: Option<String>,
    available_modes: Vec<String>,
    supports_mode_config_option: bool,
    context_window_tokens: Option<u64>,
    next_rpc_id: u64,
    last_used: Instant,
}

#[derive(Default)]
struct AcpHandshakeObservations {
    observed_model: Option<String>,
    observed_mode: Option<String>,
    observed_usage: Option<(u64, u64)>,
}

fn acp_init_advertises_auth_method(init_result: &Value, method_id: &str) -> bool {
    init_result
        .get("authMethods")
        .or_else(|| init_result.get("auth_methods"))
        .and_then(Value::as_array)
        .is_some_and(|methods| {
            methods.iter().any(|entry| {
                entry
                    .get("id")
                    .or_else(|| entry.get("methodId"))
                    .and_then(Value::as_str)
                    == Some(method_id)
            })
        })
}

fn extract_acp_model_from_config_options(val: &Value) -> (Option<String>, bool) {
    let options = val
        .get("configOptions")
        .or_else(|| val.get("config_options"))
        .and_then(Value::as_array)
        .or_else(|| val.as_array());
    let Some(options) = options else {
        return (None, false);
    };
    for opt in options {
        let is_model = opt
            .get("id")
            .or_else(|| opt.get("configId"))
            .and_then(Value::as_str)
            == Some("model");
        if is_model {
            let current = opt
                .get("currentValue")
                .or_else(|| opt.get("current_value"))
                .or_else(|| opt.get("value"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            return (current, true);
        }
    }
    (None, false)
}

fn extract_acp_session_model_info(session_res: &Value) -> (Option<String>, bool) {
    let models_current = session_res
        .pointer("/models/currentModelId")
        .or_else(|| session_res.pointer("/models/current_model_id"))
        .or_else(|| session_res.get("currentModelId"))
        .or_else(|| session_res.get("current_model_id"))
        .or_else(|| session_res.get("modelId"))
        .or_else(|| session_res.get("model_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let (cfg_model, supports_cfg) = extract_acp_model_from_config_options(session_res);
    (models_current.or(cfg_model), supports_cfg)
}

fn extract_acp_update_model(update: &Value) -> Option<String> {
    let kind = update.get("sessionUpdate").and_then(Value::as_str)?;
    match kind {
        "current_model_update" | "model_update" => update
            .get("modelId")
            .or_else(|| update.get("model_id"))
            .or_else(|| update.get("currentModelId"))
            .or_else(|| update.get("current_model_id"))
            .or_else(|| update.get("model"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        "config_option_update" => {
            let is_direct_model = update
                .get("id")
                .or_else(|| update.get("configId"))
                .and_then(Value::as_str)
                == Some("model");
            if is_direct_model {
                update
                    .get("currentValue")
                    .or_else(|| update.get("current_value"))
                    .or_else(|| update.get("value"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            } else {
                extract_acp_model_from_config_options(update).0
            }
        }
        _ => None,
    }
}

fn collect_acp_config_option_values(opt: &Value, out: &mut Vec<String>) {
    let Some(entries) = opt.get("options").and_then(Value::as_array) else {
        return;
    };
    for entry in entries {
        if let Some(val) = entry
            .get("value")
            .or_else(|| entry.get("id"))
            .or_else(|| entry.get("modeId"))
            .or_else(|| entry.get("mode_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && !out.iter().any(|existing| existing == val)
        {
            out.push(val.to_string());
        }
        if entry.get("options").and_then(Value::as_array).is_some() {
            collect_acp_config_option_values(entry, out);
        }
    }
}

fn extract_acp_mode_from_config_options(val: &Value) -> (Option<String>, Vec<String>, bool) {
    let options = val
        .get("configOptions")
        .or_else(|| val.get("config_options"))
        .and_then(Value::as_array)
        .or_else(|| val.as_array());
    let Some(options) = options else {
        return (None, Vec::new(), false);
    };
    for opt in options {
        let is_mode = opt
            .get("id")
            .or_else(|| opt.get("configId"))
            .and_then(Value::as_str)
            == Some("mode");
        if is_mode {
            let current = opt
                .get("currentValue")
                .or_else(|| opt.get("current_value"))
                .or_else(|| opt.get("value"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let mut available = Vec::new();
            collect_acp_config_option_values(opt, &mut available);
            return (current, available, true);
        }
    }
    (None, Vec::new(), false)
}

fn extract_acp_session_mode_info(session_res: &Value) -> (Option<String>, Vec<String>, bool) {
    let modes_current = session_res
        .pointer("/modes/currentModeId")
        .or_else(|| session_res.pointer("/modes/current_mode_id"))
        .or_else(|| session_res.get("currentModeId"))
        .or_else(|| session_res.get("current_mode_id"))
        .or_else(|| session_res.get("modeId"))
        .or_else(|| session_res.get("mode_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let mut available_modes = Vec::new();
    let advertised = session_res
        .pointer("/modes/availableModes")
        .or_else(|| session_res.pointer("/modes/available_modes"))
        .or_else(|| session_res.get("availableModes"))
        .or_else(|| session_res.get("available_modes"))
        .and_then(Value::as_array);
    if let Some(entries) = advertised {
        for entry in entries {
            let mode_id = entry
                .as_str()
                .or_else(|| {
                    entry
                        .get("id")
                        .or_else(|| entry.get("modeId"))
                        .or_else(|| entry.get("mode_id"))
                        .or_else(|| entry.get("value"))
                        .and_then(Value::as_str)
                })
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if let Some(mode_id) = mode_id
                && !available_modes.iter().any(|existing| existing == mode_id)
            {
                available_modes.push(mode_id.to_string());
            }
        }
    }

    let (cfg_mode, cfg_available, supports_cfg) = extract_acp_mode_from_config_options(session_res);
    for mode_id in cfg_available {
        if !available_modes.iter().any(|existing| existing == &mode_id) {
            available_modes.push(mode_id);
        }
    }
    (modes_current.or(cfg_mode), available_modes, supports_cfg)
}

fn extract_acp_update_mode(update: &Value) -> Option<String> {
    let kind = update.get("sessionUpdate").and_then(Value::as_str)?;
    match kind {
        "current_mode_update" | "mode_update" => update
            .get("currentModeId")
            .or_else(|| update.get("current_mode_id"))
            .or_else(|| update.get("modeId"))
            .or_else(|| update.get("mode_id"))
            .or_else(|| update.get("mode"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        "config_option_update" => {
            let is_direct_mode = update
                .get("id")
                .or_else(|| update.get("configId"))
                .and_then(Value::as_str)
                == Some("mode");
            if is_direct_mode {
                update
                    .get("currentValue")
                    .or_else(|| update.get("current_value"))
                    .or_else(|| update.get("value"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            } else {
                extract_acp_mode_from_config_options(update).0
            }
        }
        _ => None,
    }
}

type LiveAcpSessionPool = Arc<StdMutex<HashMap<(OrgId, ChatSessionId), LiveAcpSession>>>;

/// Honest ACP `clientCapabilities`: Dispatch returns `-32601` for client-side `fs/*` and
/// `terminal/*` RPCs and enforces autonomy via `cwd`, `mcpServers`, and `session/request_permission`.
/// For Cursor ACP, advertises `_meta.parameterizedModelPicker = true` so base model selection and
/// per-option `session/set_config_option` calls are supported.
fn build_acp_chat_client_capabilities(runtime_kind: RuntimeKind) -> Value {
    if runtime_kind == RuntimeKind::CursorCloud {
        json!({
            "fs": {
                "readTextFile": false,
                "writeTextFile": false,
            },
            "terminal": false,
            "_meta": {
                "parameterizedModelPicker": true,
            },
        })
    } else {
        json!({
            "fs": {
                "readTextFile": false,
                "writeTextFile": false,
            },
            "terminal": false,
        })
    }
}

fn build_acp_chat_mcp_servers(
    mcp_bin: &str,
    bridge: Option<(&McpBridgeConfig, Option<&AcpMcpTokenFile>)>,
) -> Value {
    let Some((bridge, token_file)) = bridge else {
        return json!([]);
    };
    let mut env_entries: Vec<Value> = Vec::new();
    for (k, v) in &bridge.extra_env {
        if !is_acp_mcp_ignored_extra_env_key(k) {
            env_entries.push(json!({ "name": k, "value": v }));
        }
    }
    env_entries.push(json!({
        "name": "DISPATCH_SERVER_URL",
        "value": bridge.endpoint_url,
    }));
    if let Some(token_file) = token_file {
        env_entries.push(json!({
            "name": "DISPATCH_WORKER_TOKEN_FILE",
            "value": token_file.path_str(),
        }));
    } else {
        env_entries.push(json!({
            "name": "DISPATCH_WORKER_TOKEN",
            "value": bridge.worker_token.expose(),
        }));
    }
    let resolved_bin = {
        let trimmed = mcp_bin.trim();
        if trimmed.is_empty() {
            "dispatch-mcp"
        } else {
            trimmed
        }
    };
    json!([
        {
            "name": "dispatch",
            "command": resolved_bin,
            "args": [],
            "env": env_entries,
        }
    ])
}

fn is_acp_session_expired_error(code: Option<i64>, message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    matches!(code, Some(-32601 | -32002 | -32001))
        || lower.contains("not found")
        || lower.contains("expired")
        || lower.contains("unknown session")
        || lower.contains("does not exist")
        || lower.contains("invalid session")
        || lower.contains("no such session")
        || lower.contains("unsupported")
}

fn is_acp_set_model_session_expired_error(code: Option<i64>, message: &str) -> bool {
    if matches!(code, Some(-32601 | -32602)) {
        return false;
    }
    let lower = message.trim().to_ascii_lowercase();
    if lower.contains("unknown session")
        || lower.contains("session not found")
        || lower.contains("session expired")
        || lower.contains("no such session")
        || lower.contains("invalid session")
        || lower.contains("session does not exist")
        || lower.contains("expired session")
    {
        return true;
    }
    if matches!(code, Some(-32001 | -32002)) {
        return lower.is_empty() || (lower.contains("session") && !lower.contains("auth"));
    }
    false
}

fn is_acp_model_rejection_error(code: Option<i64>, message: &str) -> bool {
    if code == Some(-32603) || is_acp_set_model_session_expired_error(code, message) {
        return false;
    }
    if code == Some(-32602) {
        return true;
    }
    let lower = message.to_ascii_lowercase();
    if lower.contains("invalid model")
        || lower.contains("unknown model")
        || lower.contains("unsupported model")
        || lower.contains("model not found")
        || lower.contains("model not allowed")
        || lower.contains("unrecognized model")
        || lower.contains("invalid config")
        || lower.contains("invalid option")
        || lower.contains("invalid value")
        || lower.contains("unsupported option")
        || lower.contains("unknown option")
    {
        return true;
    }
    lower.contains("model")
        && (lower.contains("invalid")
            || lower.contains("unsupported")
            || lower.contains("unknown")
            || lower.contains("not found")
            || lower.contains("not allowed")
            || lower.contains("unrecognized")
            || lower.contains("rejected")
            || lower.contains("disallowed")
            || lower.contains("no such"))
}

fn classify_acp_set_model_error(
    diagnostic_label: &str,
    requested: &str,
    resumed_session: bool,
    code: Option<i64>,
    message: &str,
    secrets: &[&str],
) -> ChatProviderError {
    let safe_msg = sanitize_provider_text(message, secrets);
    if resumed_session && is_acp_set_model_session_expired_error(code, &safe_msg) {
        return ChatProviderError::HandleExpired { reason: safe_msg };
    }
    if is_acp_model_rejection_error(code, &safe_msg) {
        return ChatProviderError::Unavailable {
            reason: format!(
                "{diagnostic_label} ACP rejected requested model `{}`: {safe_msg}. Choose an available model in Agent Settings.",
                sanitize_provider_text(requested, secrets),
            ),
            retryable: false,
        };
    }
    ChatProviderError::Unavailable {
        reason: format!("{diagnostic_label} ACP `session/set_model` error: {safe_msg}"),
        retryable: true,
    }
}

#[allow(clippy::too_many_arguments)]
async fn read_acp_handshake_response_raw(
    conn: &mut dyn AcpChatConnection,
    diagnostic_label: &'static str,
    expected_id: u64,
    operation: &'static str,
    deadline: tokio::time::Instant,
    cancel_rx: &mut watch::Receiver<Option<String>>,
    secrets: &[&str],
    mut handshake_obs: Option<&mut AcpHandshakeObservations>,
) -> Result<Result<Value, (Option<i64>, String)>, ChatProviderError> {
    loop {
        let pending_cancel = cancel_rx.borrow().clone();
        if let Some(reason) = pending_cancel {
            return Err(ChatProviderError::Interrupted {
                partial_text: None,
                reason: sanitize_provider_text(&reason, secrets),
            });
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(ChatProviderError::Unavailable {
                reason: format!("{diagnostic_label} ACP `{operation}` timed out"),
                retryable: true,
            });
        }
        let next_frame = tokio::select! {
            _ = cancel_rx.changed() => {
                let reason = cancel_rx
                    .borrow()
                    .clone()
                    .unwrap_or_else(|| "interrupted by owner".to_string());
                return Err(ChatProviderError::Interrupted {
                    partial_text: None,
                    reason: sanitize_provider_text(&reason, secrets),
                });
            }
            res = timeout(remaining, conn.recv_frame()) => match res {
                Err(_) => {
                    return Err(ChatProviderError::Unavailable {
                        reason: format!("{diagnostic_label} ACP `{operation}` timed out"),
                        retryable: true,
                    });
                }
                Ok(inner) => inner?,
            }
        };

        let Some(val) = next_frame else {
            return Err(ChatProviderError::Unavailable {
                reason: format!(
                    "{diagnostic_label} ACP stdout closed before `{operation}` completed"
                ),
                retryable: true,
            });
        };

        // Server-to-client requests during handshake (method + non-null id) must be answered
        // fail-closed so the subprocess never hangs during initialize/session setup.
        if let (Some(req_method), Some(req_id)) = (
            val.get("method").and_then(Value::as_str),
            val.get("id").filter(|v| !v.is_null()),
        ) {
            let reply = if req_method == "session/request_permission" {
                build_acp_chat_permission_response(
                    req_id,
                    val.get("params").unwrap_or(&Value::Null),
                    false,
                )
            } else {
                json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {
                        "code": -32601,
                        "message": format!("method not supported during handshake: {req_method}"),
                    }
                })
            };
            let _ = conn.send_frame(reply).await;
            continue;
        }

        // Observe model & usage notifications emitted during handshake while skipping replayed
        // history deltas.
        if let Some(method) = val.get("method").and_then(Value::as_str) {
            if method == "session/update"
                && let Some(obs) = handshake_obs.as_deref_mut()
                && let Some(update) = val.pointer("/params/update")
            {
                if let Some(model) = extract_acp_update_model(update) {
                    obs.observed_model = Some(sanitize_provider_text(&model, secrets));
                }
                if let Some(mode) = extract_acp_update_mode(update) {
                    obs.observed_mode = Some(sanitize_provider_text(&mode, secrets));
                }
                if update.get("sessionUpdate").and_then(Value::as_str) == Some("usage_update")
                    && let Some(usage) = extract_acp_usage_update(update)
                {
                    obs.observed_usage = Some(usage);
                }
            }
            continue;
        }

        if val.get("id").and_then(Value::as_u64) != Some(expected_id) {
            continue;
        }

        if let Some(err_val) = val.get("error").filter(|v| !v.is_null()) {
            let code = err_val.get("code").and_then(Value::as_i64);
            let raw_msg = err_val
                .get("message")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| err_val.to_string());
            let clean_msg = sanitize_provider_text(&raw_msg, secrets);
            return Ok(Err((code, clean_msg)));
        }

        return Ok(Ok(val.get("result").cloned().unwrap_or_else(|| json!({}))));
    }
}

#[allow(clippy::too_many_arguments)]
async fn read_acp_handshake_response(
    conn: &mut dyn AcpChatConnection,
    diagnostic_label: &'static str,
    expected_id: u64,
    operation: &'static str,
    deadline: tokio::time::Instant,
    cancel_rx: &mut watch::Receiver<Option<String>>,
    secrets: &[&str],
    allow_handle_expired: bool,
    handshake_obs: Option<&mut AcpHandshakeObservations>,
) -> Result<Value, ChatProviderError> {
    match read_acp_handshake_response_raw(
        conn,
        diagnostic_label,
        expected_id,
        operation,
        deadline,
        cancel_rx,
        secrets,
        handshake_obs,
    )
    .await?
    {
        Ok(res) => Ok(res),
        Err((code, clean_msg)) => {
            if allow_handle_expired && is_acp_session_expired_error(code, &clean_msg) {
                return Err(ChatProviderError::HandleExpired { reason: clean_msg });
            }
            Err(ChatProviderError::Unavailable {
                reason: format!("{diagnostic_label} ACP `{operation}` error: {clean_msg}"),
                retryable: true,
            })
        }
    }
}

/// Reusable persistent streaming ACP v1 stdio chat harness provider shared by
/// Antigravity (`agy acp --stdio`) and Local Cursor (`cursor-agent acp`).
pub struct AcpChatProvider {
    runtime_kind: RuntimeKind,
    provider_id: String,
    display_name: String,
    handle_provider_tag: &'static str,
    diagnostic_label: &'static str,
    config: Option<AcpHarnessConfig>,
    transport: Option<Arc<dyn AcpChatTransport>>,
    mcp_bin: String,
    probe_mcp_capabilities: bool,
    models: Vec<String>,
    active_cancels: ActiveReasonCancels,
    active_steers: ActiveAcpSteers,
    live_sessions: LiveAcpSessionPool,
    pool_epoch: Arc<AtomicU64>,
    pool_closed: AtomicBool,
    sweep_task_active: Arc<AtomicBool>,
    sweep_shutdown: Arc<tokio::sync::Notify>,
    sweep_teardown_lock: Arc<tokio::sync::Mutex<()>>,
    max_live_sessions: usize,
    live_session_idle_ttl: Duration,
    steer_cancel_timeout: Duration,
}

impl fmt::Debug for AcpChatProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcpChatProvider")
            .field("runtime_kind", &self.runtime_kind)
            .field("provider_id", &self.provider_id)
            .field("display_name", &self.display_name)
            .field("configured", &self.transport.is_some())
            .field("mcp_bin", &self.mcp_bin)
            .field("models", &self.models)
            .field("max_live_sessions", &self.max_live_sessions)
            .field("live_session_idle_ttl", &self.live_session_idle_ttl)
            .field("steer_cancel_timeout", &self.steer_cancel_timeout)
            .finish()
    }
}

impl AcpChatProvider {
    fn metadata_for(
        runtime_kind: RuntimeKind,
    ) -> (
        &'static str,
        &'static str,
        &'static str,
        &'static str,
        Vec<String>,
    ) {
        match runtime_kind {
            RuntimeKind::Antigravity => (
                "antigravity-acp",
                "Antigravity ACP",
                "antigravity",
                "antigravity",
                vec!["gemini-2.5-pro".to_string(), "gemini-2.5-flash".to_string()],
            ),
            RuntimeKind::CursorCloud => (
                "cursor-acp",
                "Cursor Local ACP",
                "cursor_acp",
                "cursor",
                vec![
                    "auto".to_string(),
                    "claude-4.5-sonnet".to_string(),
                    "gpt-5".to_string(),
                ],
            ),
            RuntimeKind::Codex => (
                "codex-acp",
                "Codex ACP",
                "codex_acp",
                "codex",
                vec!["gpt-5.3-codex".to_string()],
            ),
        }
    }

    /// Creates an honest unconfigured [`AcpChatProvider`] for `runtime_kind`.
    pub fn unconfigured(runtime_kind: RuntimeKind) -> Self {
        let (provider_id, display_name, handle_provider_tag, diagnostic_label, models) =
            Self::metadata_for(runtime_kind);
        Self {
            runtime_kind,
            provider_id: provider_id.to_string(),
            display_name: display_name.to_string(),
            handle_provider_tag,
            diagnostic_label,
            config: None,
            transport: None,
            mcp_bin: "dispatch-mcp".to_string(),
            probe_mcp_capabilities: false,
            models,
            active_cancels: Arc::new(StdMutex::new(HashMap::new())),
            active_steers: Arc::new(StdMutex::new(HashMap::new())),
            live_sessions: Arc::new(StdMutex::new(HashMap::new())),
            pool_epoch: Arc::new(AtomicU64::new(0)),
            pool_closed: AtomicBool::new(false),
            sweep_task_active: Arc::new(AtomicBool::new(false)),
            sweep_shutdown: Arc::new(tokio::sync::Notify::new()),
            sweep_teardown_lock: Arc::new(tokio::sync::Mutex::new(())),
            max_live_sessions: DEFAULT_MAX_LIVE_ACP_SESSIONS,
            live_session_idle_ttl: DEFAULT_LIVE_ACP_SESSION_IDLE_TTL,
            steer_cancel_timeout: DEFAULT_ACP_STEER_CANCEL_TIMEOUT,
        }
    }

    /// Creates a configured [`AcpChatProvider`] for `runtime_kind` backed by
    /// [`StdAcpChatTransport`].
    pub fn new(
        runtime_kind: RuntimeKind,
        config: AcpHarnessConfig,
    ) -> Result<Self, ChatProviderError> {
        config
            .validate_with_max_handshake_timeout(MAX_ACP_CHAT_HANDSHAKE_TIMEOUT)
            .map_err(|err| ChatProviderError::Unavailable {
                reason: err.to_string(),
                retryable: false,
            })?;
        let (_, _, _, diagnostic_label, _) = Self::metadata_for(runtime_kind);
        let transport: Arc<dyn AcpChatTransport> = Arc::new(
            StdAcpChatTransport::with_diagnostic_label(config.clone(), diagnostic_label),
        );
        let mut provider = Self::with_transport(runtime_kind, config, transport);
        provider.probe_mcp_capabilities = true;
        Ok(provider)
    }

    /// Constructs a configured [`AcpChatProvider`] backed by a custom [`AcpChatTransport`]
    /// (for deterministic in-process mock testing without spawning an external binary).
    pub fn with_transport(
        runtime_kind: RuntimeKind,
        config: AcpHarnessConfig,
        transport: Arc<dyn AcpChatTransport>,
    ) -> Self {
        let (provider_id, display_name, handle_provider_tag, diagnostic_label, models) =
            Self::metadata_for(runtime_kind);
        Self {
            runtime_kind,
            provider_id: provider_id.to_string(),
            display_name: display_name.to_string(),
            handle_provider_tag,
            diagnostic_label,
            config: Some(config),
            transport: Some(transport),
            mcp_bin: "dispatch-mcp".to_string(),
            probe_mcp_capabilities: false,
            models,
            active_cancels: Arc::new(StdMutex::new(HashMap::new())),
            active_steers: Arc::new(StdMutex::new(HashMap::new())),
            live_sessions: Arc::new(StdMutex::new(HashMap::new())),
            pool_epoch: Arc::new(AtomicU64::new(0)),
            pool_closed: AtomicBool::new(false),
            sweep_task_active: Arc::new(AtomicBool::new(false)),
            sweep_shutdown: Arc::new(tokio::sync::Notify::new()),
            sweep_teardown_lock: Arc::new(tokio::sync::Mutex::new(())),
            max_live_sessions: DEFAULT_MAX_LIVE_ACP_SESSIONS,
            live_session_idle_ttl: DEFAULT_LIVE_ACP_SESSION_IDLE_TTL,
            steer_cancel_timeout: DEFAULT_ACP_STEER_CANCEL_TIMEOUT,
        }
    }

    /// Convenience constructor for unconfigured Antigravity ACP (`agy acp --stdio`).
    pub fn antigravity_unconfigured() -> Self {
        Self::unconfigured(RuntimeKind::Antigravity)
    }

    /// Convenience constructor for Antigravity ACP (`agy acp --stdio`).
    pub fn antigravity(config: AcpHarnessConfig) -> Result<Self, ChatProviderError> {
        Self::new(RuntimeKind::Antigravity, config)
    }

    /// Convenience constructor for Antigravity ACP backed by a custom transport.
    pub fn antigravity_with_transport(
        config: AcpHarnessConfig,
        transport: Arc<dyn AcpChatTransport>,
    ) -> Self {
        Self::with_transport(RuntimeKind::Antigravity, config, transport)
    }

    /// Convenience constructor for unconfigured Cursor Local ACP (`cursor-agent acp`).
    pub fn cursor_local_unconfigured() -> Self {
        Self::unconfigured(RuntimeKind::CursorCloud)
    }

    /// Convenience constructor for Cursor Local ACP (`cursor-agent acp`).
    pub fn cursor_local(config: AcpHarnessConfig) -> Result<Self, ChatProviderError> {
        Self::new(RuntimeKind::CursorCloud, config)
    }

    /// Convenience constructor for Cursor Local ACP backed by a custom transport.
    pub fn cursor_local_with_transport(
        config: AcpHarnessConfig,
        transport: Arc<dyn AcpChatTransport>,
    ) -> Self {
        Self::with_transport(RuntimeKind::CursorCloud, config, transport)
    }

    /// Overrides the `dispatch-mcp` binary name/path injected into ACP `mcpServers` entries.
    pub fn with_mcp_bin(mut self, bin: impl Into<String>) -> Self {
        let bin = bin.into();
        let trimmed = bin.trim();
        if !trimmed.is_empty() {
            self.mcp_bin = trimmed.to_string();
        }
        self
    }

    /// Overrides the maximum number of pooled idle ACP sessions (for bounded memory/FD
    /// hygiene and deterministic LRU eviction tests).
    pub fn with_pool_limits(mut self, max_sessions: usize, idle_ttl: Duration) -> Self {
        self.max_live_sessions = max_sessions.max(1);
        self.live_session_idle_ttl = idle_ttl.max(Duration::from_millis(10));
        self
    }

    /// Overrides the mid-turn steer cancel timeout in tests.
    #[cfg(test)]
    fn with_steer_cancel_timeout(mut self, timeout: Duration) -> Self {
        self.steer_cancel_timeout = timeout;
        self
    }

    /// Enables or disables live `dispatch-mcp --print-capabilities` probing in tests.
    #[cfg(test)]
    fn with_mcp_capability_probing(mut self, enabled: bool) -> Self {
        self.probe_mcp_capabilities = enabled;
        self
    }

    /// Spawns a single lightweight background sweep task (holding only a [`std::sync::Weak`]
    /// reference to [`Self::live_sessions`]) so idle pooled ACP processes expire and terminate
    /// independently of subsequent turns without keeping [`AcpChatProvider`] alive after drop.
    fn ensure_idle_sweep_scheduled(&self) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        if self
            .sweep_task_active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let weak_pool = Arc::downgrade(&self.live_sessions);
        let active_flag = Arc::clone(&self.sweep_task_active);
        let shutdown = Arc::clone(&self.sweep_shutdown);
        let teardown_lock = Arc::clone(&self.sweep_teardown_lock);
        let idle_ttl = self.live_session_idle_ttl;
        let slack = idle_ttl.min(Duration::from_millis(25));
        tokio::spawn(async move {
            loop {
                let next_wait = {
                    let Some(pool_arc) = weak_pool.upgrade() else {
                        active_flag.store(false, Ordering::Release);
                        return;
                    };
                    let _teardown_guard = teardown_lock.lock().await;
                    let now = Instant::now();
                    let (evicted, earliest_expiry) = {
                        let mut pool = pool_arc.lock().unwrap_or_else(|e| e.into_inner());
                        let mut expired_keys = Vec::new();
                        let mut earliest: Option<Duration> = None;
                        for (k, v) in pool.iter() {
                            let elapsed = now.saturating_duration_since(v.last_used);
                            if !v.conn.is_alive() || elapsed >= idle_ttl {
                                expired_keys.push(k.clone());
                            } else {
                                let rem = idle_ttl.saturating_sub(elapsed);
                                earliest = Some(match earliest {
                                    Some(prev) => prev.min(rem),
                                    None => rem,
                                });
                            }
                        }
                        let mut evicted = Vec::with_capacity(expired_keys.len());
                        for k in expired_keys {
                            if let Some(s) = pool.remove(&k) {
                                evicted.push(s);
                            }
                        }
                        (evicted, earliest)
                    };
                    for mut stale in evicted {
                        stale.conn.terminate().await;
                    }
                    earliest_expiry
                };

                match next_wait {
                    Some(rem) => {
                        let wait = rem.saturating_add(slack);
                        tokio::select! {
                            _ = tokio::time::sleep(wait) => {}
                            _ = shutdown.notified() => {}
                        }
                    }
                    None => {
                        active_flag.store(false, Ordering::Release);
                        let needs_rearm = weak_pool.upgrade().is_some_and(|pool_arc| {
                            !pool_arc
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .is_empty()
                        });
                        if needs_rearm
                            && active_flag
                                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                                .is_ok()
                        {
                            continue;
                        }
                        return;
                    }
                }
            }
        });
    }

    /// Evicts expired or dead entries from the live session pool, optionally extracting `take_key`.
    async fn take_pooled_and_sweep(
        &self,
        take_key: &(OrgId, ChatSessionId),
    ) -> Option<LiveAcpSession> {
        let now = Instant::now();
        let (taken, evicted) = {
            let mut pool = self.live_sessions.lock().unwrap_or_else(|e| e.into_inner());
            let mut stale_keys = Vec::new();
            for (k, v) in pool.iter() {
                if !v.conn.is_alive()
                    || now.saturating_duration_since(v.last_used) >= self.live_session_idle_ttl
                {
                    stale_keys.push(k.clone());
                }
            }
            let mut evicted = Vec::with_capacity(stale_keys.len());
            for k in stale_keys {
                if let Some(s) = pool.remove(&k) {
                    evicted.push(s);
                }
            }
            let taken = pool.remove(take_key);
            (taken, evicted)
        };
        for mut stale in evicted {
            stale.conn.terminate().await;
        }
        taken
    }

    /// Inserts a healthy [`LiveAcpSession`] into the bounded pool, evicting expired,
    /// dead, replaced, or LRU entries outside the lock. If [`Self::evict_all_sessions`] closed
    /// the pool or ran since `expected_pool_epoch` was captured, terminates `session` without
    /// re-pooling or re-arming the idle sweeper.
    async fn return_to_pool(
        &self,
        key: (OrgId, ChatSessionId),
        mut session: LiveAcpSession,
        expected_pool_epoch: u64,
    ) {
        session.last_used = Instant::now();
        let now = session.last_used;
        let (repooled, evicted) = {
            let mut pool = self.live_sessions.lock().unwrap_or_else(|e| e.into_inner());
            if self.pool_closed.load(Ordering::Acquire)
                || self.pool_epoch.load(Ordering::Acquire) != expected_pool_epoch
            {
                (false, vec![session])
            } else {
                let mut to_terminate = Vec::new();
                let expired_keys: Vec<_> = pool
                    .iter()
                    .filter(|(_, v)| {
                        !v.conn.is_alive()
                            || now.saturating_duration_since(v.last_used)
                                >= self.live_session_idle_ttl
                    })
                    .map(|(k, _)| k.clone())
                    .collect();
                for k in expired_keys {
                    if let Some(s) = pool.remove(&k) {
                        to_terminate.push(s);
                    }
                }
                if let Some(replaced) = pool.insert(key.clone(), session) {
                    to_terminate.push(replaced);
                }
                while pool.len() > self.max_live_sessions {
                    let lru_key = pool
                        .iter()
                        .filter(|(k, _)| *k != &key)
                        .min_by_key(|(_, v)| v.last_used)
                        .map(|(k, _)| k.clone());
                    let Some(evict_key) = lru_key else {
                        break;
                    };
                    if let Some(s) = pool.remove(&evict_key) {
                        to_terminate.push(s);
                    }
                }
                (true, to_terminate)
            }
        };
        for mut stale in evicted {
            stale.conn.terminate().await;
        }
        if repooled {
            self.ensure_idle_sweep_scheduled();
        }
    }

    /// Honest capabilities reflecting persistent streaming ACP v1 stdio execution.
    pub const CAPABILITIES: HarnessCapabilities = HarnessCapabilities {
        supports_streaming: true,
        supports_session_resume: true,
        supports_mcp: true,
        supports_steer: true,
        supports_interrupt: true,
        supports_worktree_edits: true,
        supports_native_compact: false,
    };
}

#[async_trait]
impl HarnessProvider for AcpChatProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        self.runtime_kind
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: self.runtime_kind,
            provider_id: self.provider_id.clone(),
            display_name: self.display_name.clone(),
            configured: self.transport.is_some(),
            models: self.models.clone(),
            capabilities: Self::CAPABILITIES,
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        let turn_pool_epoch = self.pool_epoch.load(Ordering::Acquire);
        let (Some(config), Some(transport)) = (self.config.clone(), self.transport.clone()) else {
            return Err(ChatProviderError::Unconfigured);
        };

        let mut secret_refs: Vec<&str> = Vec::with_capacity(1);
        if let Some(ref bridge) = req.mcp_bridge {
            secret_refs.push(bridge.worker_token.expose());
        }

        // Register interrupt channel with RAII cleanup guard.
        let (cancel_tx, mut cancel_rx) = watch::channel::<Option<String>>(None);
        let turn_key = (req.session_id.clone(), req.turn_id.clone());
        {
            let mut map = self
                .active_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.insert(turn_key.clone(), cancel_tx);
        }
        let _cancel_guard = MapEntryGuard {
            map: Arc::clone(&self.active_cancels),
            key: turn_key.clone(),
        };

        // Defense-in-depth: never attach unrestricted MCP credentials or repo worktree cwd under
        // `PlanReadOnly`, even if a caller passes them directly. Explicitly room-scoped comms
        // bridges (`comms_room_scoped == true`) are permitted because the server strictly limits
        // their ephemeral token to the single active room turn (only the 5 room-scoped MCP tools;
        // all `/api/v1/worker/tasks/*` endpoints and `open_agent_room` return `403 Forbidden`).
        let effective_handle_cwd = if req.effective_autonomy == ChatAutonomyMode::PlanReadOnly {
            None
        } else {
            req.working_directory.clone()
        };
        let effective_mcp_bridge = if req.effective_autonomy == ChatAutonomyMode::PlanReadOnly {
            req.mcp_bridge
                .as_ref()
                .filter(|b| comms_room_scoped_bridge_room_id(b).is_some())
        } else {
            req.mcp_bridge.as_ref()
        };
        let is_comms_room_scoped_turn =
            req.mcp_bridge.as_ref().is_some_and(|b| b.comms_room_scoped);
        let expected_comms_room_id =
            effective_mcp_bridge.and_then(comms_room_scoped_bridge_room_id);
        let is_comms_room_scoped_mcp = expected_comms_room_id.is_some();
        let has_malformed_comms_bridge =
            effective_mcp_bridge.is_some_and(|b| b.comms_room_scoped) && !is_comms_room_scoped_mcp;
        let isolate_git_config = !has_malformed_comms_bridge
            && (is_comms_room_scoped_mcp
                || (effective_handle_cwd.is_none()
                    && matches!(
                        req.effective_autonomy,
                        ChatAutonomyMode::ApprovalRequired | ChatAutonomyMode::AutoEdit
                    )));
        let desired_has_mcp = effective_mcp_bridge.is_some();
        let current_mcp_fp = fingerprint_mcp_bridge(&self.mcp_bin, effective_mcp_bridge);
        let requested_model = req
            .model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let mcp_supports_dynamic_token_file = if desired_has_mcp {
            if self.probe_mcp_capabilities {
                probe_mcp_dynamic_token_file(&self.mcp_bin).await
            } else {
                true
            }
        } else {
            true
        };
        if desired_has_mcp && !mcp_supports_dynamic_token_file {
            tracing::warn!(
                provider = self.diagnostic_label,
                "dispatch-mcp does not advertise dynamic_token_file capability; falling back to static DISPATCH_WORKER_TOKEN without warm pooling"
            );
        }

        // Validate whether an existing handle is eligible for resume (`cwd`, `has_mcp`, and
        // `autonomy` must all match fail-closed so PlanReadOnly and AutoEdit/ApprovalRequired
        // sessions are never cross-reused).
        let candidate_session_id = req.existing_handle.as_ref().and_then(|v| {
            if v.get("provider").and_then(Value::as_str) != Some(self.handle_provider_tag) {
                return None;
            }
            let sid = v
                .get("session_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())?;
            let handle_cwd = v.get("cwd").and_then(Value::as_str);
            let cwd_matches = handle_cwd == effective_handle_cwd.as_deref();
            let mcp_matches = v.get("has_mcp").and_then(Value::as_bool) == Some(desired_has_mcp);
            let autonomy_matches =
                v.get("autonomy").and_then(Value::as_str) == Some(req.effective_autonomy.as_str());
            (cwd_matches && mcp_matches && autonomy_matches).then(|| sid.to_string())
        });

        let session_pool_key = (req.org_id.clone(), req.session_id.clone());
        let pooled = self.take_pooled_and_sweep(&session_pool_key).await;

        let mut deadline = tokio::time::Instant::now() + req.timeout;
        let handshake_deadline =
            (tokio::time::Instant::now() + config.handshake_timeout).min(deadline);

        let mut handshake_obs = AcpHandshakeObservations::default();

        // Reuse an active healthy live child process (with or without MCP attached) when
        // `(session_id, cwd, has_mcp, autonomy)` and the stable MCP bridge fingerprint all match;
        // otherwise terminate any stale pooled child and establish a fresh ACP stdio connection
        // (`initialize` -> optional `authenticate` -> `session/load` or `session/new`).
        let (mut live, resumed_session, mut active_mcp_token_guard) = match pooled {
            Some(mut existing)
                if candidate_session_id.as_deref() == Some(existing.acp_session_id.as_str())
                    && existing.handle_cwd == effective_handle_cwd
                    && existing.has_mcp == desired_has_mcp
                    && existing.autonomy == req.effective_autonomy
                    && existing.mcp_fingerprint == current_mcp_fp
                    && !(existing.requested_model.is_some() && requested_model.is_none())
                    && existing.conn.is_alive()
                    && (!desired_has_mcp
                        || (mcp_supports_dynamic_token_file
                            && existing.mcp_token_file.is_some())) =>
            {
                let token_guard = if let Some(bridge) = effective_mcp_bridge {
                    let tf = existing
                        .mcp_token_file
                        .as_ref()
                        .expect("verified mcp_token_file.is_some() for pooled MCP session");
                    match ActiveAcpMcpTokenGuard::arm(Arc::clone(tf), bridge.worker_token.expose())
                    {
                        Ok(guard) => Some(guard),
                        Err(err) => {
                            existing.conn.terminate().await;
                            return Err(err);
                        }
                    }
                } else {
                    None
                };
                existing.conn.drain_stale_frames();
                existing.last_used = Instant::now();
                (existing, true, token_guard)
            }
            other => {
                if let Some(mut stale) = other {
                    stale.conn.terminate().await;
                }
                let (mcp_token_file, token_guard) = if let Some(bridge) = effective_mcp_bridge
                    && mcp_supports_dynamic_token_file
                {
                    let tf = Arc::new(AcpMcpTokenFile::create()?);
                    let guard =
                        ActiveAcpMcpTokenGuard::arm(Arc::clone(&tf), bridge.worker_token.expose())?;
                    (Some(tf), Some(guard))
                } else {
                    (None, None)
                };
                let connect_wd = effective_handle_cwd.as_deref().map(Path::new);
                let sandbox_mode = os_sandbox_from_kernel(kernel_acp::resolve_acp_os_sandbox(
                    autonomy_to_kernel(req.effective_autonomy),
                ));
                let (mut conn, resolved_cwd_path) = transport
                    .connect_with_sandbox(connect_wd, isolate_git_config, sandbox_mode)
                    .await?;
                let resolved_cwd_path =
                    std::fs::canonicalize(&resolved_cwd_path).unwrap_or(resolved_cwd_path);
                let Some(resolved_cwd) = resolved_cwd_path.to_str().map(str::to_string) else {
                    conn.terminate().await;
                    return Err(ChatProviderError::Unavailable {
                        reason: "ACP working directory is not valid UTF-8".to_string(),
                        retryable: false,
                    });
                };

                let mut next_rpc_id: u64 = 2;

                // 1. ACP `initialize` (id = 1) advertising honest `clientCapabilities`.
                let init_msg = json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": 1,
                        "clientInfo": {
                            "name": "dispatch-server",
                            "version": env!("CARGO_PKG_VERSION"),
                        },
                        "clientCapabilities": build_acp_chat_client_capabilities(self.runtime_kind),
                    }
                });
                if let Err(err) = conn.send_frame(init_msg).await {
                    conn.terminate().await;
                    return Err(err);
                }
                let init_res = match read_acp_handshake_response(
                    conn.as_mut(),
                    self.diagnostic_label,
                    1,
                    "initialize",
                    handshake_deadline,
                    &mut cancel_rx,
                    &secret_refs,
                    false,
                    Some(&mut handshake_obs),
                )
                .await
                {
                    Ok(res) => res,
                    Err(err) => {
                        conn.terminate().await;
                        return Err(err);
                    }
                };
                let agent_supports_load_session = init_res
                    .pointer("/agentCapabilities/loadSession")
                    .and_then(Value::as_bool)
                    .unwrap_or(true);

                // 1b. Cursor ACP (`cursor-agent acp`) advertises `cursor_login` in `authMethods`
                //     and requires an explicit `authenticate` call before `session/load` / `session/new`.
                if self.runtime_kind == RuntimeKind::CursorCloud
                    && acp_init_advertises_auth_method(&init_res, "cursor_login")
                {
                    let auth_id = next_rpc_id;
                    next_rpc_id += 1;
                    let auth_msg = json!({
                        "jsonrpc": "2.0",
                        "id": auth_id,
                        "method": "authenticate",
                        "params": {
                            "methodId": "cursor_login",
                        }
                    });
                    if let Err(err) = conn.send_frame(auth_msg).await {
                        conn.terminate().await;
                        return Err(err);
                    }
                    if let Err(err) = read_acp_handshake_response(
                        conn.as_mut(),
                        self.diagnostic_label,
                        auth_id,
                        "authenticate",
                        handshake_deadline,
                        &mut cancel_rx,
                        &secret_refs,
                        false,
                        Some(&mut handshake_obs),
                    )
                    .await
                    {
                        conn.terminate().await;
                        return Err(err);
                    }
                }

                // 2. `session/load` (when resuming compatible handle and agent did not declare
                //    `loadSession: false`) or `session/new`.
                let session_rpc_id = next_rpc_id;
                next_rpc_id += 1;
                let mcp_servers = build_acp_chat_mcp_servers(
                    &self.mcp_bin,
                    effective_mcp_bridge.map(|b| (b, mcp_token_file.as_deref())),
                );
                let (acp_session_id, session_res, resumed) =
                    if agent_supports_load_session && let Some(prev_sid) = candidate_session_id {
                        let load_msg = json!({
                            "jsonrpc": "2.0",
                            "id": session_rpc_id,
                            "method": "session/load",
                            "params": {
                                "sessionId": prev_sid,
                                "cwd": resolved_cwd,
                                "mcpServers": mcp_servers,
                            }
                        });
                        if let Err(err) = conn.send_frame(load_msg).await {
                            conn.terminate().await;
                            return Err(err);
                        }
                        let load_res = match read_acp_handshake_response(
                            conn.as_mut(),
                            self.diagnostic_label,
                            session_rpc_id,
                            "session/load",
                            handshake_deadline,
                            &mut cancel_rx,
                            &secret_refs,
                            true,
                            Some(&mut handshake_obs),
                        )
                        .await
                        {
                            Ok(res) => res,
                            Err(err) => {
                                conn.terminate().await;
                                return Err(err);
                            }
                        };
                        let resolved_sid = load_res
                            .get("sessionId")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .unwrap_or(&prev_sid)
                            .to_string();
                        (resolved_sid, load_res, true)
                    } else {
                        let new_msg = json!({
                            "jsonrpc": "2.0",
                            "id": session_rpc_id,
                            "method": "session/new",
                            "params": {
                                "cwd": resolved_cwd,
                                "mcpServers": mcp_servers,
                            }
                        });
                        if let Err(err) = conn.send_frame(new_msg).await {
                            conn.terminate().await;
                            return Err(err);
                        }
                        let new_res = match read_acp_handshake_response(
                            conn.as_mut(),
                            self.diagnostic_label,
                            session_rpc_id,
                            "session/new",
                            handshake_deadline,
                            &mut cancel_rx,
                            &secret_refs,
                            false,
                            Some(&mut handshake_obs),
                        )
                        .await
                        {
                            Ok(res) => res,
                            Err(err) => {
                                conn.terminate().await;
                                return Err(err);
                            }
                        };
                        let Some(sid) = new_res
                            .get("sessionId")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string)
                        else {
                            conn.terminate().await;
                            return Err(ChatProviderError::Unavailable {
                                reason: format!(
                                    "{} ACP `session/new` response omitted `sessionId`",
                                    self.diagnostic_label
                                ),
                                retryable: true,
                            });
                        };
                        (sid, new_res, false)
                    };

                let (session_model, supports_model_config_option) =
                    extract_acp_session_model_info(&session_res);
                let active_model = session_model
                    .map(|m| sanitize_provider_text(&m, &secret_refs))
                    .or_else(|| handshake_obs.observed_model.clone());
                let (session_mode, available_modes, supports_mode_config_option) =
                    extract_acp_session_mode_info(&session_res);
                let active_mode = session_mode
                    .map(|m| sanitize_provider_text(&m, &secret_refs))
                    .or_else(|| handshake_obs.observed_mode.clone());
                let context_window_tokens = handshake_obs.observed_usage.map(|(_, max)| max);

                (
                    LiveAcpSession {
                        conn,
                        mcp_token_file,
                        acp_session_id,
                        handle_cwd: effective_handle_cwd.clone(),
                        resolved_cwd,
                        has_mcp: desired_has_mcp,
                        autonomy: req.effective_autonomy,
                        mcp_fingerprint: current_mcp_fp,
                        requested_model: None,
                        active_model,
                        supports_model_config_option,
                        active_mode,
                        available_modes,
                        supports_mode_config_option,
                        context_window_tokens,
                        next_rpc_id,
                        last_used: Instant::now(),
                    },
                    resumed,
                    token_guard,
                )
            }
        };

        // 2b. Apply requested model.
        //     - For Cursor ACP (`parameterizedModelPicker: true`), parse `(base_id, params)`,
        //       first call `session/set_config_option(configId: "model", value: base_id)`, and then
        //       apply each `(param_id, param_value)` via `session/set_config_option` (fail-closed
        //       if any parameter is rejected). If the base call fails with `-32601` or a model
        //       rejection on a legacy Cursor CLI when params are present, fall back once to full
        //       `session/set_model(requested)` / `session/set_config_option(model, requested)`.
        //     - For other ACP harnesses (e.g. Antigravity), call `session/set_model` with fallback
        //       to `session/set_config_option`. Fail closed if rejected so Dispatch NEVER silently
        //       runs `auto` while reporting the requested model.
        if let Some(requested) = requested_model
            && live.active_model.as_deref() != Some(requested)
        {
            let set_model_deadline =
                (tokio::time::Instant::now() + config.handshake_timeout).min(deadline);

            if self.runtime_kind == RuntimeKind::CursorCloud {
                if let Err(msg) = crate::hosts::validate_parameterized_model_params(requested) {
                    live.conn.terminate().await;
                    return Err(ChatProviderError::Unavailable {
                        reason: format!(
                            "{} ACP rejected model `{}`: {}",
                            self.diagnostic_label,
                            sanitize_provider_text(requested, &secret_refs),
                            msg
                        ),
                        retryable: false,
                    });
                }
                let (base_id, params) = crate::hosts::parse_parameterized_model_id(requested);
                let set_base_id = live.next_rpc_id;
                live.next_rpc_id += 1;
                let set_base_msg = json!({
                    "jsonrpc": "2.0",
                    "id": set_base_id,
                    "method": "session/set_config_option",
                    "params": {
                        "sessionId": live.acp_session_id,
                        "configId": "model",
                        "value": base_id,
                    }
                });
                if let Err(err) = live.conn.send_frame(set_base_msg).await {
                    live.conn.terminate().await;
                    return Err(err);
                }
                handshake_obs.observed_model = None;
                let set_base_res = match read_acp_handshake_response_raw(
                    live.conn.as_mut(),
                    self.diagnostic_label,
                    set_base_id,
                    "session/set_config_option",
                    set_model_deadline,
                    &mut cancel_rx,
                    &secret_refs,
                    Some(&mut handshake_obs),
                )
                .await
                {
                    Ok(res) => res,
                    Err(err) => {
                        live.conn.terminate().await;
                        return Err(err);
                    }
                };

                match set_base_res {
                    Ok(base_val) => {
                        let advertised_options: Option<Vec<(String, String, Vec<String>)>> =
                            base_val
                                .get("configOptions")
                                .and_then(Value::as_array)
                                .map(|arr| {
                                    let mut opts = Vec::new();
                                    for opt in arr {
                                        let Some(id) = opt
                                            .get("id")
                                            .and_then(Value::as_str)
                                            .map(str::trim)
                                            .filter(|s| !s.is_empty())
                                        else {
                                            continue;
                                        };
                                        let cat = opt
                                            .get("category")
                                            .and_then(Value::as_str)
                                            .unwrap_or("");
                                        if crate::hosts::is_reserved_model_param_key(id)
                                            || cat.eq_ignore_ascii_case("mode")
                                            || cat.eq_ignore_ascii_case("model")
                                        {
                                            continue;
                                        }
                                        let choices: Vec<String> = opt
                                            .get("options")
                                            .or_else(|| opt.get("values"))
                                            .and_then(Value::as_array)
                                            .map(|items| {
                                                items
                                                    .iter()
                                                    .filter_map(|item| {
                                                        item.as_str()
                                                            .or_else(|| {
                                                                item.get("value")
                                                                    .or_else(|| item.get("id"))
                                                                    .and_then(Value::as_str)
                                                            })
                                                            .map(str::trim)
                                                            .filter(|s| !s.is_empty())
                                                            .map(str::to_string)
                                                    })
                                                    .collect()
                                            })
                                            .unwrap_or_default();
                                        opts.push((
                                            id.to_string(),
                                            crate::hosts::canonical_model_param_dimension(id),
                                            choices,
                                        ));
                                    }
                                    opts
                                });
                        for (param_id, param_value) in &params {
                            let param_dim = crate::hosts::canonical_model_param_dimension(param_id);
                            let (effective_config_id, effective_value): (&str, &str) = if let Some(
                                ref opts,
                            ) =
                                advertised_options
                            {
                                let Some((advertised_id, _, choices)) = opts
                                    .iter()
                                    .find(|(id, _, _)| id == *param_id)
                                    .or_else(|| opts.iter().find(|(_, dim, _)| *dim == param_dim))
                                else {
                                    live.conn.terminate().await;
                                    return Err(ChatProviderError::Unavailable {
                                        reason: format!(
                                            "{} ACP rejected model `{}` (option `{}` is not advertised for this model)",
                                            self.diagnostic_label,
                                            sanitize_provider_text(requested, &secret_refs),
                                            sanitize_provider_text(param_id, &secret_refs),
                                        ),
                                        retryable: false,
                                    });
                                };
                                let resolved_val = if choices.is_empty() {
                                    *param_value
                                } else {
                                    let target_norm = crate::hosts::canonical_model_param_value(
                                        &param_dim,
                                        param_value,
                                    );
                                    choices
                                        .iter()
                                        .find(|c| c.as_str() == *param_value)
                                        .or_else(|| {
                                            choices.iter().find(|c| {
                                                crate::hosts::canonical_model_param_value(
                                                    &param_dim, c,
                                                ) == target_norm
                                            })
                                        })
                                        .map(String::as_str)
                                        .unwrap_or(*param_value)
                                };
                                (advertised_id.as_str(), resolved_val)
                            } else {
                                (*param_id, *param_value)
                            };
                            let set_param_id = live.next_rpc_id;
                            live.next_rpc_id += 1;
                            let set_param_msg = json!({
                                "jsonrpc": "2.0",
                                "id": set_param_id,
                                "method": "session/set_config_option",
                                "params": {
                                    "sessionId": live.acp_session_id,
                                    "configId": effective_config_id,
                                    "value": effective_value,
                                }
                            });
                            if let Err(err) = live.conn.send_frame(set_param_msg).await {
                                live.conn.terminate().await;
                                return Err(err);
                            }
                            let set_param_res = match read_acp_handshake_response_raw(
                                live.conn.as_mut(),
                                self.diagnostic_label,
                                set_param_id,
                                "session/set_config_option",
                                set_model_deadline,
                                &mut cancel_rx,
                                &secret_refs,
                                Some(&mut handshake_obs),
                            )
                            .await
                            {
                                Ok(res) => res,
                                Err(err) => {
                                    live.conn.terminate().await;
                                    return Err(err);
                                }
                            };
                            if let Err((p_code, p_msg)) = set_param_res {
                                live.conn.terminate().await;
                                if resumed_session
                                    && is_acp_set_model_session_expired_error(p_code, &p_msg)
                                {
                                    return Err(ChatProviderError::HandleExpired {
                                        reason: sanitize_provider_text(&p_msg, &secret_refs),
                                    });
                                }
                                let is_rejection = is_acp_model_rejection_error(p_code, &p_msg);
                                let clean_param_msg = sanitize_provider_text(&p_msg, &secret_refs);
                                return Err(ChatProviderError::Unavailable {
                                    reason: format!(
                                        "{} ACP rejected model `{}` (option `{}={}` failed: {})",
                                        self.diagnostic_label,
                                        sanitize_provider_text(requested, &secret_refs),
                                        sanitize_provider_text(param_id, &secret_refs),
                                        sanitize_provider_text(param_value, &secret_refs),
                                        clean_param_msg,
                                    ),
                                    retryable: !is_rejection,
                                });
                            }
                        }

                        if !params.is_empty() {
                            live.active_model =
                                Some(sanitize_provider_text(requested, &secret_refs));
                        } else {
                            let (cfg_model, _) = extract_acp_model_from_config_options(&base_val);
                            live.active_model = cfg_model
                                .map(|m| sanitize_provider_text(&m, &secret_refs))
                                .or_else(|| handshake_obs.observed_model.clone())
                                .or_else(|| Some(sanitize_provider_text(requested, &secret_refs)));
                        }
                    }
                    Err((err_code, err_msg)) => {
                        if resumed_session
                            && is_acp_set_model_session_expired_error(err_code, &err_msg)
                        {
                            live.conn.terminate().await;
                            return Err(ChatProviderError::HandleExpired {
                                reason: sanitize_provider_text(&err_msg, &secret_refs),
                            });
                        }

                        let err_msg_lower = err_msg.to_ascii_lowercase();
                        let config_option_unsupported = !live.supports_model_config_option
                            && err_code == Some(-32602)
                            && (err_msg_lower.contains("config")
                                || err_msg_lower.contains("unknown option"));
                        let base_model_rejected = !config_option_unsupported
                            && err_code != Some(-32601)
                            && !params.is_empty()
                            && is_acp_model_rejection_error(err_code, &err_msg);
                        let should_try_legacy_full = err_code == Some(-32601)
                            || config_option_unsupported
                            || base_model_rejected;

                        if should_try_legacy_full {
                            let set_model_id = live.next_rpc_id;
                            live.next_rpc_id += 1;
                            let set_model_msg = json!({
                                "jsonrpc": "2.0",
                                "id": set_model_id,
                                "method": "session/set_model",
                                "params": {
                                    "sessionId": live.acp_session_id,
                                    "modelId": requested,
                                }
                            });
                            if let Err(err) = live.conn.send_frame(set_model_msg).await {
                                live.conn.terminate().await;
                                if !matches!(err, ChatProviderError::Interrupted { .. })
                                    && base_model_rejected
                                {
                                    return Err(classify_acp_set_model_error(
                                        self.diagnostic_label,
                                        requested,
                                        resumed_session,
                                        err_code,
                                        &err_msg,
                                        &secret_refs,
                                    ));
                                }
                                return Err(err);
                            }
                            handshake_obs.observed_model = None;
                            let set_model_res = match read_acp_handshake_response_raw(
                                live.conn.as_mut(),
                                self.diagnostic_label,
                                set_model_id,
                                "session/set_model",
                                set_model_deadline,
                                &mut cancel_rx,
                                &secret_refs,
                                Some(&mut handshake_obs),
                            )
                            .await
                            {
                                Ok(res) => res,
                                Err(err) => {
                                    live.conn.terminate().await;
                                    if !matches!(err, ChatProviderError::Interrupted { .. })
                                        && base_model_rejected
                                    {
                                        return Err(classify_acp_set_model_error(
                                            self.diagnostic_label,
                                            requested,
                                            resumed_session,
                                            err_code,
                                            &err_msg,
                                            &secret_refs,
                                        ));
                                    }
                                    return Err(err);
                                }
                            };
                            match set_model_res {
                                Ok(ok_val) => {
                                    let (reported, _) = extract_acp_session_model_info(&ok_val);
                                    live.active_model = reported
                                        .map(|m| sanitize_provider_text(&m, &secret_refs))
                                        .or_else(|| handshake_obs.observed_model.clone())
                                        .or_else(|| {
                                            Some(sanitize_provider_text(requested, &secret_refs))
                                        });
                                }
                                Err((sm_code, sm_msg)) => {
                                    if resumed_session
                                        && is_acp_set_model_session_expired_error(sm_code, &sm_msg)
                                    {
                                        live.conn.terminate().await;
                                        return Err(ChatProviderError::HandleExpired {
                                            reason: sanitize_provider_text(&sm_msg, &secret_refs),
                                        });
                                    }
                                    if sm_code == Some(-32601) && base_model_rejected {
                                        let set_full_cfg_id = live.next_rpc_id;
                                        live.next_rpc_id += 1;
                                        let set_full_cfg_msg = json!({
                                            "jsonrpc": "2.0",
                                            "id": set_full_cfg_id,
                                            "method": "session/set_config_option",
                                            "params": {
                                                "sessionId": live.acp_session_id,
                                                "configId": "model",
                                                "value": requested,
                                            }
                                        });
                                        if let Err(err) =
                                            live.conn.send_frame(set_full_cfg_msg).await
                                        {
                                            live.conn.terminate().await;
                                            return Err(err);
                                        }
                                        handshake_obs.observed_model = None;
                                        let set_full_cfg_res =
                                            match read_acp_handshake_response_raw(
                                                live.conn.as_mut(),
                                                self.diagnostic_label,
                                                set_full_cfg_id,
                                                "session/set_config_option",
                                                set_model_deadline,
                                                &mut cancel_rx,
                                                &secret_refs,
                                                Some(&mut handshake_obs),
                                            )
                                            .await
                                            {
                                                Ok(res) => res,
                                                Err(err) => {
                                                    live.conn.terminate().await;
                                                    return Err(err);
                                                }
                                            };
                                        match set_full_cfg_res {
                                            Ok(cfg_val) => {
                                                let (cfg_model, _) =
                                                    extract_acp_model_from_config_options(&cfg_val);
                                                live.active_model = cfg_model
                                                    .map(|m| {
                                                        sanitize_provider_text(&m, &secret_refs)
                                                    })
                                                    .or_else(|| {
                                                        handshake_obs.observed_model.clone()
                                                    })
                                                    .or_else(|| {
                                                        Some(sanitize_provider_text(
                                                            requested,
                                                            &secret_refs,
                                                        ))
                                                    });
                                            }
                                            Err((fc_code, fc_msg)) => {
                                                let (final_code, final_msg) =
                                                    if fc_code == Some(-32601) {
                                                        (err_code, err_msg)
                                                    } else {
                                                        (fc_code, fc_msg)
                                                    };
                                                live.conn.terminate().await;
                                                return Err(classify_acp_set_model_error(
                                                    self.diagnostic_label,
                                                    requested,
                                                    resumed_session,
                                                    final_code,
                                                    &final_msg,
                                                    &secret_refs,
                                                ));
                                            }
                                        }
                                    } else {
                                        let (final_code, final_msg) = if sm_code == Some(-32601)
                                            && err_code != Some(-32601)
                                        {
                                            (err_code, err_msg)
                                        } else {
                                            (sm_code, sm_msg)
                                        };
                                        live.conn.terminate().await;
                                        return Err(classify_acp_set_model_error(
                                            self.diagnostic_label,
                                            requested,
                                            resumed_session,
                                            final_code,
                                            &final_msg,
                                            &secret_refs,
                                        ));
                                    }
                                }
                            }
                        } else {
                            live.conn.terminate().await;
                            return Err(classify_acp_set_model_error(
                                self.diagnostic_label,
                                requested,
                                resumed_session,
                                err_code,
                                &err_msg,
                                &secret_refs,
                            ));
                        }
                    }
                }
            } else {
                let set_model_id = live.next_rpc_id;
                live.next_rpc_id += 1;
                let set_model_msg = json!({
                    "jsonrpc": "2.0",
                    "id": set_model_id,
                    "method": "session/set_model",
                    "params": {
                        "sessionId": live.acp_session_id,
                        "modelId": requested,
                    }
                });
                if let Err(err) = live.conn.send_frame(set_model_msg).await {
                    live.conn.terminate().await;
                    return Err(err);
                }
                // Clear any pre-switch model observed during `session/new` / `session/load` while
                // preserving `observed_usage`, so a stale pre-switch update cannot shadow a `{}` switch.
                handshake_obs.observed_model = None;
                let set_model_res = match read_acp_handshake_response_raw(
                    live.conn.as_mut(),
                    self.diagnostic_label,
                    set_model_id,
                    "session/set_model",
                    set_model_deadline,
                    &mut cancel_rx,
                    &secret_refs,
                    Some(&mut handshake_obs),
                )
                .await
                {
                    Ok(res) => res,
                    Err(err) => {
                        live.conn.terminate().await;
                        return Err(err);
                    }
                };
                match set_model_res {
                    Ok(ok_val) => {
                        let (reported, _) = extract_acp_session_model_info(&ok_val);
                        live.active_model = reported
                            .map(|m| sanitize_provider_text(&m, &secret_refs))
                            .or_else(|| handshake_obs.observed_model.clone())
                            .or_else(|| Some(sanitize_provider_text(requested, &secret_refs)));
                    }
                    Err((err_code, err_msg)) => {
                        if resumed_session
                            && is_acp_set_model_session_expired_error(err_code, &err_msg)
                        {
                            live.conn.terminate().await;
                            return Err(ChatProviderError::HandleExpired {
                                reason: sanitize_provider_text(&err_msg, &secret_refs),
                            });
                        }
                        if live.supports_model_config_option || err_code == Some(-32601) {
                            let set_cfg_id = live.next_rpc_id;
                            live.next_rpc_id += 1;
                            let set_cfg_msg = json!({
                                "jsonrpc": "2.0",
                                "id": set_cfg_id,
                                "method": "session/set_config_option",
                                "params": {
                                    "sessionId": live.acp_session_id,
                                    "configId": "model",
                                    "value": requested,
                                }
                            });
                            if let Err(err) = live.conn.send_frame(set_cfg_msg).await {
                                live.conn.terminate().await;
                                return Err(err);
                            }
                            handshake_obs.observed_model = None;
                            let set_cfg_res = match read_acp_handshake_response_raw(
                                live.conn.as_mut(),
                                self.diagnostic_label,
                                set_cfg_id,
                                "session/set_config_option",
                                set_model_deadline,
                                &mut cancel_rx,
                                &secret_refs,
                                Some(&mut handshake_obs),
                            )
                            .await
                            {
                                Ok(res) => res,
                                Err(err) => {
                                    live.conn.terminate().await;
                                    return Err(err);
                                }
                            };
                            match set_cfg_res {
                                Ok(cfg_val) => {
                                    let (cfg_model, _) =
                                        extract_acp_model_from_config_options(&cfg_val);
                                    live.active_model = cfg_model
                                        .map(|m| sanitize_provider_text(&m, &secret_refs))
                                        .or_else(|| handshake_obs.observed_model.clone())
                                        .or_else(|| {
                                            Some(sanitize_provider_text(requested, &secret_refs))
                                        });
                                }
                                Err((cfg_code, cfg_err_msg)) => {
                                    let (final_code, final_msg) =
                                        if cfg_code == Some(-32601) && err_code != Some(-32601) {
                                            (err_code, err_msg)
                                        } else {
                                            (cfg_code, cfg_err_msg)
                                        };
                                    live.conn.terminate().await;
                                    return Err(classify_acp_set_model_error(
                                        self.diagnostic_label,
                                        requested,
                                        resumed_session,
                                        final_code,
                                        &final_msg,
                                        &secret_refs,
                                    ));
                                }
                            }
                        } else {
                            live.conn.terminate().await;
                            return Err(classify_acp_set_model_error(
                                self.diagnostic_label,
                                requested,
                                resumed_session,
                                err_code,
                                &err_msg,
                                &secret_refs,
                            ));
                        }
                    }
                }
            }
        }
        if let Some(requested) = requested_model {
            live.requested_model = Some(requested.to_string());
        }

        // 2c. Synchronize native ACP session mode with effective autonomy:
        //     - `PlanReadOnly` switches to `"plan"` when advertised so the harness enters native
        //       read-only planning mode (while Dispatch still enforces `declined_read_only` +
        //       detaches `cwd` & `mcp` as defense-in-depth).
        //     - Non-`PlanReadOnly` modes step back out of `"plan"` into `"default"` or `"agent"`,
        //       never into harness-level `"accept-edits"`, so Dispatch's `session/request_permission`
        //       policy stays authoritative.
        //     RPC rejections are non-fatal (logged) because Dispatch enforces the mode guardrails
        //     regardless of whether the harness honors `session/set_mode`.
        if let Some(target_mode) = desired_acp_mode_for_autonomy(
            req.effective_autonomy,
            live.active_mode.as_deref(),
            &live.available_modes,
        ) {
            let set_mode_id = live.next_rpc_id;
            live.next_rpc_id += 1;
            let set_mode_msg = json!({
                "jsonrpc": "2.0",
                "id": set_mode_id,
                "method": "session/set_mode",
                "params": {
                    "sessionId": live.acp_session_id,
                    "modeId": target_mode,
                }
            });
            if let Err(err) = live.conn.send_frame(set_mode_msg).await {
                live.conn.terminate().await;
                return Err(err);
            }
            let set_mode_deadline =
                (tokio::time::Instant::now() + config.handshake_timeout).min(deadline);
            handshake_obs.observed_mode = None;
            let set_mode_res = match read_acp_handshake_response_raw(
                live.conn.as_mut(),
                self.diagnostic_label,
                set_mode_id,
                "session/set_mode",
                set_mode_deadline,
                &mut cancel_rx,
                &secret_refs,
                Some(&mut handshake_obs),
            )
            .await
            {
                Ok(res) => res,
                Err(err) => {
                    live.conn.terminate().await;
                    return Err(err);
                }
            };
            match set_mode_res {
                Ok(ok_val) => {
                    let (reported, _, _) = extract_acp_session_mode_info(&ok_val);
                    live.active_mode = reported
                        .map(|m| sanitize_provider_text(&m, &secret_refs))
                        .or_else(|| handshake_obs.observed_mode.clone())
                        .or_else(|| Some(target_mode.to_string()));
                }
                Err((err_code, err_msg)) => {
                    if resumed_session && is_acp_set_model_session_expired_error(err_code, &err_msg)
                    {
                        live.conn.terminate().await;
                        return Err(ChatProviderError::HandleExpired {
                            reason: sanitize_provider_text(&err_msg, &secret_refs),
                        });
                    }
                    if live.supports_mode_config_option || err_code == Some(-32601) {
                        let set_cfg_id = live.next_rpc_id;
                        live.next_rpc_id += 1;
                        let set_cfg_msg = json!({
                            "jsonrpc": "2.0",
                            "id": set_cfg_id,
                            "method": "session/set_config_option",
                            "params": {
                                "sessionId": live.acp_session_id,
                                "configId": "mode",
                                "value": target_mode,
                            }
                        });
                        if let Err(err) = live.conn.send_frame(set_cfg_msg).await {
                            live.conn.terminate().await;
                            return Err(err);
                        }
                        handshake_obs.observed_mode = None;
                        let set_cfg_res = match read_acp_handshake_response_raw(
                            live.conn.as_mut(),
                            self.diagnostic_label,
                            set_cfg_id,
                            "session/set_config_option",
                            set_mode_deadline,
                            &mut cancel_rx,
                            &secret_refs,
                            Some(&mut handshake_obs),
                        )
                        .await
                        {
                            Ok(res) => res,
                            Err(err) => {
                                live.conn.terminate().await;
                                return Err(err);
                            }
                        };
                        match set_cfg_res {
                            Ok(cfg_val) => {
                                let (cfg_mode, _, _) =
                                    extract_acp_mode_from_config_options(&cfg_val);
                                live.active_mode = cfg_mode
                                    .map(|m| sanitize_provider_text(&m, &secret_refs))
                                    .or_else(|| handshake_obs.observed_mode.clone())
                                    .or_else(|| Some(target_mode.to_string()));
                            }
                            Err((cfg_code, cfg_err_msg)) => {
                                if resumed_session
                                    && is_acp_set_model_session_expired_error(
                                        cfg_code,
                                        &cfg_err_msg,
                                    )
                                {
                                    live.conn.terminate().await;
                                    return Err(ChatProviderError::HandleExpired {
                                        reason: sanitize_provider_text(&cfg_err_msg, &secret_refs),
                                    });
                                }
                                tracing::warn!(
                                    provider = self.diagnostic_label,
                                    target_mode,
                                    code = ?cfg_code,
                                    error = %sanitize_provider_text(&cfg_err_msg, &secret_refs),
                                    "ACP session/set_config_option(mode) rejected; continuing with Dispatch autonomy guardrails"
                                );
                            }
                        }
                    } else {
                        tracing::warn!(
                            provider = self.diagnostic_label,
                            target_mode,
                            code = ?err_code,
                            error = %sanitize_provider_text(&err_msg, &secret_refs),
                            "ACP session/set_mode rejected; continuing with Dispatch autonomy guardrails"
                        );
                    }
                }
            }
        }

        let mut actual_model: Option<String> = live.active_model.clone();

        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: self.runtime_kind,
                model: actual_model.clone().or_else(|| req.model.clone()),
                resumed_session,
            })
            .await;

        let mut last_emitted_used_tokens: Option<u64> = None;
        let mut emitted_turn_usage = false;
        if let Some((used_tokens, max_tokens)) = handshake_obs.observed_usage
            && max_tokens > 0
        {
            live.context_window_tokens = Some(max_tokens);
            last_emitted_used_tokens = Some(used_tokens);
            let _ = event_tx
                .send(ChatTurnEvent::ContextUsageUpdated {
                    used_tokens,
                    max_tokens,
                })
                .await;
        }

        let mut prompt_rpc_id = live.next_rpc_id;
        live.next_rpc_id += 1;
        let prompt_msg = json!({
            "jsonrpc": "2.0",
            "id": prompt_rpc_id,
            "method": "session/prompt",
            "params": {
                "sessionId": live.acp_session_id,
                "prompt": [
                    {
                        "type": "text",
                        "text": build_harness_prompt(&req),
                    }
                ]
            }
        });
        if let Err(err) = live.conn.send_frame(prompt_msg).await {
            live.conn.terminate().await;
            return Err(err);
        }

        // Register mid-turn steer channel once handshake has succeeded and the initial
        // `session/prompt` is in flight. `_steer_guard` is declared after `steer_state` so
        // on exit `_steer_guard` unregisters first and `steer_state` closes & drains second.
        let (steer_tx, steer_rx) = mpsc::unbounded_channel::<AcpSteerCmd>();
        let mut steer_state = AcpSteerState::new(steer_rx);
        {
            let mut map = self.active_steers.lock().unwrap_or_else(|e| e.into_inner());
            map.insert(turn_key.clone(), steer_tx);
        }
        let _steer_guard = MapEntryGuard {
            map: Arc::clone(&self.active_steers),
            key: turn_key,
        };
        let mut steer_cancel_deadline: Option<tokio::time::Instant> = None;

        let mut accumulated = String::new();
        let mut needs_paragraph_break = false;
        let mut current_prompt_emitted_delta = false;
        let mut active_subagents: HashMap<String, String> = HashMap::new();
        let mut active_tool_names: HashMap<String, String> = HashMap::new();
        let mut tracked_cursor_tool_calls = CursorTrackedToolCalls::default();
        let mut buffered_acp_frames: VecDeque<(Value, usize)> = VecDeque::new();
        let mut buffered_acp_bytes: usize = 0;
        let cancel_grace = config.cancel_grace;
        let steer_cancel_timeout = self.steer_cancel_timeout;
        let approval_timeout = req.approval_timeout;

        // Helper closure-free async cancel drain: sends `session/cancel`, drains for up to
        // `cancel_grace`, terminates process group cleanly, and returns `Interrupted`.
        #[allow(clippy::too_many_arguments)]
        async fn graceful_acp_cancel(
            live: &mut LiveAcpSession,
            prompt_rpc_id: u64,
            cancel_grace: Duration,
            accumulated: &mut String,
            needs_paragraph_break: &mut bool,
            event_tx: &mpsc::Sender<ChatTurnEvent>,
            secrets: &[&str],
            reason: String,
        ) -> ChatProviderError {
            let cancel_note = json!({
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": { "sessionId": live.acp_session_id }
            });
            let _ = live.conn.send_frame(cancel_note).await;

            let grace_deadline = tokio::time::Instant::now() + cancel_grace;
            loop {
                let rem = grace_deadline.saturating_duration_since(tokio::time::Instant::now());
                if rem.is_zero() {
                    break;
                }
                match timeout(rem, live.conn.recv_frame()).await {
                    Ok(Ok(Some(val))) => {
                        if val.get("method").is_none()
                            && val.get("id").and_then(Value::as_u64) == Some(prompt_rpc_id)
                        {
                            break;
                        }
                        if let Some(method) = val.get("method").and_then(Value::as_str)
                            && val.get("id").is_none_or(Value::is_null)
                        {
                            let params = val.get("params").cloned().unwrap_or_else(|| json!({}));
                            if method == "session/update"
                                && let Some(kind) = params
                                    .get("update")
                                    .and_then(|u| u.get("sessionUpdate"))
                                    .and_then(Value::as_str)
                                && matches!(
                                    kind,
                                    "tool_call"
                                        | "tool_call_update"
                                        | "agent_thought_chunk"
                                        | "plan"
                                )
                                && !accumulated.is_empty()
                            {
                                *needs_paragraph_break = true;
                            }
                            match normalize_acp_notification(method, &params) {
                                Some(ChatTurnEvent::DeltaText { delta }) => {
                                    let mut safe = sanitize_provider_text(&delta, secrets);
                                    if !safe.is_empty() {
                                        if *needs_paragraph_break {
                                            let sep = paragraph_break_separator(accumulated, &safe);
                                            if !sep.is_empty() {
                                                safe = format!("{sep}{safe}");
                                            }
                                            *needs_paragraph_break = false;
                                        }
                                        push_bounded_accumulated(
                                            accumulated,
                                            &safe,
                                            DEFAULT_MAX_RESPONSE_BYTES,
                                        );
                                        let _ = event_tx
                                            .send(ChatTurnEvent::DeltaText { delta: safe })
                                            .await;
                                    }
                                }
                                Some(
                                    ChatTurnEvent::ToolCallStarted { .. }
                                    | ChatTurnEvent::ToolCallCompleted { .. }
                                    | ChatTurnEvent::SubAgentUpdated { .. },
                                ) if !accumulated.is_empty() => {
                                    *needs_paragraph_break = true;
                                }
                                _ => {}
                            }
                        }
                    }
                    _ => break,
                }
            }
            live.conn.terminate().await;
            let redacted_partial = sanitize_provider_text(accumulated, secrets);
            let partial = (!redacted_partial.trim().is_empty()).then_some(redacted_partial);
            ChatProviderError::Interrupted {
                partial_text: partial,
                reason: sanitize_provider_text(&reason, secrets),
            }
        }

        loop {
            let pending_cancel = cancel_rx.borrow().clone();
            if let Some(reason) = pending_cancel {
                steer_state.close_with_err(|| ChatProviderError::Unavailable {
                    reason: "cannot steer an interrupted turn".to_string(),
                    retryable: false,
                });
                return Err(graceful_acp_cancel(
                    &mut live,
                    prompt_rpc_id,
                    cancel_grace,
                    &mut accumulated,
                    &mut needs_paragraph_break,
                    &event_tx,
                    &secret_refs,
                    reason,
                )
                .await);
            }

            let now = tokio::time::Instant::now();
            if let Some(steer_dl) = steer_cancel_deadline
                && now >= steer_dl
            {
                let err = ChatProviderError::Unavailable {
                    reason: format!("{} ACP steer cancel timed out", self.diagnostic_label),
                    retryable: true,
                };
                steer_state.close_with_err(|| err.clone());
                live.conn.terminate().await;
                return Err(err);
            }

            let remaining = deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                let err = ChatProviderError::Unavailable {
                    reason: format!("{} ACP chat turn timed out", self.diagnostic_label),
                    retryable: true,
                };
                steer_state.close_with_err(|| err.clone());
                let cancel_note = json!({
                    "jsonrpc": "2.0",
                    "method": "session/cancel",
                    "params": { "sessionId": live.acp_session_id }
                });
                let _ = live.conn.send_frame(cancel_note).await;
                live.conn.terminate().await;
                return Err(err);
            }

            let frame = if let Some((buffered, bytes)) = buffered_acp_frames.pop_front() {
                buffered_acp_bytes = buffered_acp_bytes.saturating_sub(bytes);
                buffered
            } else {
                let (wait_budget, timed_out_for_steer) = match steer_cancel_deadline {
                    Some(steer_dl) if steer_dl <= deadline => {
                        (steer_dl.saturating_duration_since(now), true)
                    }
                    _ => (remaining, false),
                };
                tokio::select! {
                    biased;
                    _ = cancel_rx.changed() => {
                        let reason = cancel_rx
                            .borrow()
                            .clone()
                            .unwrap_or_else(|| "interrupted by owner".to_string());
                        steer_state.close_with_err(|| ChatProviderError::Unavailable {
                            reason: "cannot steer an interrupted turn".to_string(),
                            retryable: false,
                        });
                        return Err(graceful_acp_cancel(
                            &mut live,
                            prompt_rpc_id,
                            cancel_grace,
                            &mut accumulated,
                            &mut needs_paragraph_break,
                            &event_tx,
                            &secret_refs,
                            reason,
                        )
                        .await);
                    }
                    Some(cmd) = steer_state.rx.recv() => {
                        if cmd.is_stale() {
                            continue;
                        }
                        if cancel_rx.borrow().is_some() {
                            let _ = cmd.ack.send(Err(ChatProviderError::Unavailable {
                                reason: "cannot steer an interrupted turn".to_string(),
                                retryable: false,
                            }));
                            continue;
                        }
                        steer_state.pending.push_back(cmd);
                        if steer_cancel_deadline.is_none() {
                            let cancel_note = json!({
                                "jsonrpc": "2.0",
                                "method": "session/cancel",
                                "params": { "sessionId": live.acp_session_id }
                            });
                            if let Err(err) = live.conn.send_frame(cancel_note).await {
                                steer_state.close_with_err(|| err.clone());
                                live.conn.terminate().await;
                                return Err(err);
                            }
                            steer_cancel_deadline =
                                Some(tokio::time::Instant::now() + steer_cancel_timeout);
                        }
                        continue;
                    }
                    res = timeout(wait_budget, live.conn.recv_frame()) => match res {
                        Err(_) => {
                            if timed_out_for_steer {
                                let err = ChatProviderError::Unavailable {
                                    reason: format!(
                                        "{} ACP steer cancel timed out",
                                        self.diagnostic_label
                                    ),
                                    retryable: true,
                                };
                                steer_state.close_with_err(|| err.clone());
                                live.conn.terminate().await;
                                return Err(err);
                            }
                            let err = ChatProviderError::Unavailable {
                                reason: format!("{} ACP chat turn timed out", self.diagnostic_label),
                                retryable: true,
                            };
                            steer_state.close_with_err(|| err.clone());
                            let cancel_note = json!({
                                "jsonrpc": "2.0",
                                "method": "session/cancel",
                                "params": { "sessionId": live.acp_session_id }
                            });
                            let _ = live.conn.send_frame(cancel_note).await;
                            live.conn.terminate().await;
                            return Err(err);
                        }
                        Ok(Err(err)) => {
                            steer_state.close_with_err(|| err.clone());
                            live.conn.terminate().await;
                            return Err(err);
                        }
                        Ok(Ok(None)) => {
                            let pending_cancel_eof = cancel_rx.borrow().clone();
                            if let Some(reason) = pending_cancel_eof {
                                steer_state.close_with_err(|| ChatProviderError::Unavailable {
                                    reason: "cannot steer an interrupted turn".to_string(),
                                    retryable: false,
                                });
                                live.conn.terminate().await;
                                let safe_partial = sanitize_provider_text(&accumulated, &secret_refs);
                                return Err(ChatProviderError::Interrupted {
                                    partial_text: (!safe_partial.trim().is_empty())
                                        .then_some(safe_partial),
                                    reason: sanitize_provider_text(&reason, &secret_refs),
                                });
                            }
                            let err = ChatProviderError::Unavailable {
                                reason: format!(
                                    "{} ACP process closed before turn completed",
                                    self.diagnostic_label
                                ),
                                retryable: true,
                            };
                            steer_state.close_with_err(|| err.clone());
                            live.conn.terminate().await;
                            return Err(err);
                        }
                        Ok(Ok(Some(val))) => val,
                    }
                }
            };

            // 1. Server-to-client requests carry BOTH `method` and non-null `id`. Handle these
            //    BEFORE client response matching so server request IDs can NEVER collide with
            //    client RPC IDs (e.g. `prompt_rpc_id`).
            if let (Some(req_method), Some(req_id)) = (
                frame.get("method").and_then(Value::as_str),
                frame.get("id").filter(|v| !v.is_null()),
            ) {
                let params = frame.get("params").cloned().unwrap_or_else(|| json!({}));
                if req_method == "session/request_permission" {
                    // If we already sent `session/cancel` for a pending steer, auto-decline any
                    // late permission request from the cancelling prompt without creating a user
                    // approval card so the cancelling prompt settles cleanly and the steer can start.
                    if steer_cancel_deadline.is_some() {
                        if self.runtime_kind == RuntimeKind::CursorCloud {
                            retire_cursor_permission_request_tool_calls(
                                &params,
                                &live.acp_session_id,
                                &mut tracked_cursor_tool_calls,
                            );
                        }
                        let reject_reply =
                            build_acp_chat_permission_response(req_id, &params, false);
                        if let Err(err) = live.conn.send_frame(reject_reply).await {
                            steer_state.close_with_err(|| err.clone());
                            live.conn.terminate().await;
                            return Err(err);
                        }
                        continue;
                    }
                    let cursor_correlation = if self.runtime_kind == RuntimeKind::CursorCloud {
                        correlate_cursor_acp_permission_request(
                            &params,
                            &live.acp_session_id,
                            &mut tracked_cursor_tool_calls,
                            Some(live.resolved_cwd.as_str()),
                            isolate_git_config,
                        )
                    } else {
                        CursorPermissionCorrelation::NotApplicable
                    };
                    let classification_params = match &cursor_correlation {
                        CursorPermissionCorrelation::Correlated {
                            classification_params,
                            ..
                        } => classification_params,
                        CursorPermissionCorrelation::MissingOrRejected {
                            classification_params: Some(classification_params),
                        } => classification_params,
                        CursorPermissionCorrelation::NotApplicable
                        | CursorPermissionCorrelation::MissingOrRejected {
                            classification_params: None,
                        } => &params,
                    };
                    let (tool_kind, action, summary) =
                        classify_acp_permission_request(classification_params, &secret_refs);
                    let looks_like_mcp =
                        acp_permission_looks_like_mcp(classification_params, &tool_kind);
                    let mut waited_on_approval_bridge = false;
                    let mut approval_bridge_card_id: Option<DecisionCardId> = None;
                    let mut suspended_turn_budget: Option<Duration> = None;
                    let cursor_correlation_rejected = matches!(
                        cursor_correlation,
                        CursorPermissionCorrelation::MissingOrRejected { .. }
                    );
                    let extracted_options = extract_acp_permission_options(&params);
                    let tool_kind_class = classify_acp_tool_kind_class(&tool_kind);
                    let has_dispatch_chat_mcp_bridge =
                        effective_mcp_bridge.is_some_and(|b| !b.comms_room_scoped);
                    let verified_comms_room_mcp = !cursor_correlation_rejected
                        && is_comms_room_scoped_mcp
                        && is_verified_comms_room_mcp_permission_request_for_runtime(
                            classification_params,
                            expected_comms_room_id,
                            self.runtime_kind,
                        );
                    let verified_dispatch_chat_mcp = !cursor_correlation_rejected
                        && has_dispatch_chat_mcp_bridge
                        && !is_comms_room_scoped_mcp
                        && is_verified_dispatch_chat_mcp_permission_request_for_runtime(
                            classification_params,
                            self.runtime_kind,
                        );
                    let paths_confined = !cursor_correlation_rejected
                        && !looks_like_mcp
                        && effective_handle_cwd.is_some()
                        && acp_permission_paths_confined(
                            &tool_kind,
                            classification_params,
                            Some(live.resolved_cwd.as_str()),
                        );
                    let safe_read_only_inspection = !cursor_correlation_rejected
                        && !looks_like_mcp
                        && is_safe_read_only_acp_permission_for_correlation(
                            &cursor_correlation,
                            &params,
                            &tool_kind,
                            self.runtime_kind,
                            live.resolved_cwd.as_str(),
                            isolate_git_config,
                        );
                    let workspace_confined_command = !cursor_correlation_rejected
                        && !looks_like_mcp
                        && effective_handle_cwd.is_some()
                        && is_workspace_confined_acp_command_permission_request(
                            classification_params,
                            &tool_kind,
                            self.runtime_kind,
                            Some(live.resolved_cwd.as_str()),
                        );
                    let op_facts = OperationFacts {
                        action: action_type_to_kernel(action),
                        tool_kind: tool_kind_class,
                        has_working_dir: effective_handle_cwd.is_some(),
                        os_sandbox_active: live.conn.os_sandbox_active(),
                        cursor_correlation_rejected,
                        is_comms_room_scoped_mcp,
                        has_dispatch_chat_mcp_bridge,
                        has_malformed_comms_bridge,
                        looks_like_mcp,
                        verified_comms_room_mcp,
                        verified_dispatch_chat_mcp,
                        paths_confined,
                        safe_read_only_inspection,
                        workspace_confined_command,
                    };
                    let kernel_autonomy = autonomy_to_kernel(req.effective_autonomy);
                    let kernel_sandbox_mode = kernel_acp::resolve_acp_os_sandbox(kernel_autonomy);
                    let pre_decision = kernel_acp::decide_acp_permission(
                        kernel_autonomy,
                        kernel_sandbox_mode,
                        op_facts,
                        extracted_options.availability,
                        ApprovalDecision::Pending,
                        LeaseActive::Active,
                    );
                    let (pre_wire_selection, approval_decision) = match pre_decision {
                        AcpPermissionDecision::AutoAllow {
                            reason,
                            wire_option,
                        } => {
                            let (resolution, reason_text) = match reason {
                                AcpAutoAllowReason::CommsRoomMcp => (
                                    "auto_approved_comms_room_mcp",
                                    "verified room-scoped Dispatch MCP tool permitted",
                                ),
                                AcpAutoAllowReason::DispatchMcp => (
                                    "auto_approved_dispatch_mcp",
                                    "verified Dispatch MCP tool permitted",
                                ),
                                AcpAutoAllowReason::ReadOnlyInspection => (
                                    "auto_approved_read_only_inspection",
                                    "safe read-only inspection permitted under approval_required autonomy",
                                ),
                                AcpAutoAllowReason::FullAccess => (
                                    "auto_approved_full_access",
                                    "permitted under full_access autonomy",
                                ),
                                AcpAutoAllowReason::AutoEditWorkspace => (
                                    "auto_approved",
                                    "permitted under auto_edit workspace autonomy",
                                ),
                                AcpAutoAllowReason::AutoEditWorkspaceCommand => (
                                    "auto_approved_workspace_command",
                                    if live.conn.os_sandbox_active() {
                                        "OS-sandboxed workspace-confined command permitted under auto_edit autonomy"
                                    } else {
                                        "workspace-confined command permitted under auto_edit autonomy"
                                    },
                                ),
                                AcpAutoAllowReason::AutoApproveSandboxedWorkspace => (
                                    "auto_approved",
                                    "permitted under OS-sandboxed auto_approve workspace autonomy",
                                ),
                                AcpAutoAllowReason::AutoApproveSandboxedWorkspaceCommand => (
                                    "auto_approved_workspace_command",
                                    "OS-sandboxed workspace-confined command permitted under auto_approve autonomy",
                                ),
                                AcpAutoAllowReason::UnboundAutoEditReadOnlyInspection => (
                                    "auto_approved_read_only_inspection",
                                    "safe read-only inspection permitted under unbound auto_edit autonomy",
                                ),
                            };
                            let _ = event_tx
                                .send(ChatTurnEvent::ApprovalResolved {
                                    decision_card_id: None,
                                    approved: true,
                                    resolution: resolution.to_string(),
                                    reason: Some(reason_text.to_string()),
                                })
                                .await;
                            (Some(wire_option), None)
                        }
                        AcpPermissionDecision::Decline {
                            wire_option,
                            reason,
                        } => {
                            let (resolution, reason_text, log_msg) = match reason {
                                AcpDeclineReason::ReadOnly => (
                                    "declined_read_only",
                                    "permission request blocked under plan_read_only autonomy",
                                    "declined ACP permission request under plan_read_only",
                                ),
                                AcpDeclineReason::LeaseLost => (
                                    "declined_lease_lost",
                                    "permission request declined because turn lease was lost",
                                    "declined ACP permission request because turn lease was lost",
                                ),
                                AcpDeclineReason::ApprovalRejected => (
                                    "declined_approval_rejected",
                                    "permission request declined by approval policy",
                                    "declined ACP permission request due to rejected approval",
                                ),
                                AcpDeclineReason::ApprovalUnresolved => (
                                    "declined_approval_unresolved",
                                    "permission request declined because approval was unresolved",
                                    "declined ACP permission request because approval was unresolved",
                                ),
                                AcpDeclineReason::MissingAllowOnce => (
                                    "declined_missing_allow_once",
                                    "persistent allow_always grants are not permitted for single-action approvals",
                                    "declined ACP permission request because allow_once option was unavailable",
                                ),
                            };
                            let (tool_call_keys, safe_tool_name, safe_title) =
                                redacted_acp_permission_log_fields(
                                    classification_params,
                                    &secret_refs,
                                );
                            tracing::warn!(
                                runtime = %self.diagnostic_label,
                                autonomy = %req.effective_autonomy.as_str(),
                                comms_room_scoped = is_comms_room_scoped_mcp,
                                tool_kind = %tool_kind,
                                tool_name = %safe_tool_name,
                                tool_call_keys = ?tool_call_keys,
                                title = %safe_title,
                                decline_reason = ?reason,
                                "{log_msg}"
                            );
                            let _ = event_tx
                                .send(ChatTurnEvent::ApprovalResolved {
                                    decision_card_id: None,
                                    approved: false,
                                    resolution: resolution.to_string(),
                                    reason: Some(reason_text.to_string()),
                                })
                                .await;
                            (Some(wire_option), None)
                        }
                        AcpPermissionDecision::AllowApproved { wire_option } => {
                            (Some(wire_option), None)
                        }
                        AcpPermissionDecision::NeedsApproval => {
                            if effective_mcp_bridge.is_some() && looks_like_mcp {
                                let (tool_call_keys, safe_tool_name, safe_title) =
                                    redacted_acp_permission_log_fields(
                                        classification_params,
                                        &secret_refs,
                                    );
                                tracing::warn!(
                                    runtime = %self.diagnostic_label,
                                    autonomy = %req.effective_autonomy.as_str(),
                                    comms_room_scoped = is_comms_room_scoped_mcp,
                                    tool_kind = %tool_kind,
                                    tool_name = %safe_tool_name,
                                    tool_call_keys = ?tool_call_keys,
                                    title = %safe_title,
                                    "ACP MCP-like permission request fell through to approval bridge"
                                );
                            }
                            let pre_cancel = cancel_rx.borrow().clone();
                            if let Some(reason) = pre_cancel {
                                steer_state.close_with_err(|| ChatProviderError::Unavailable {
                                    reason: "cannot steer an interrupted turn".to_string(),
                                    retryable: false,
                                });
                                let reject_reply =
                                    build_acp_chat_permission_response(req_id, &params, false);
                                let _ = live.conn.send_frame(reject_reply).await;
                                return Err(graceful_acp_cancel(
                                    &mut live,
                                    prompt_rpc_id,
                                    cancel_grace,
                                    &mut accumulated,
                                    &mut needs_paragraph_break,
                                    &event_tx,
                                    &secret_refs,
                                    reason,
                                )
                                .await);
                            }
                            let pre_remaining_turn_budget =
                                deadline.saturating_duration_since(tokio::time::Instant::now());
                            if pre_remaining_turn_budget.is_zero() {
                                let err = ChatProviderError::Unavailable {
                                    reason: format!(
                                        "{} ACP chat turn timed out waiting for approval",
                                        self.diagnostic_label
                                    ),
                                    retryable: true,
                                };
                                steer_state.close_with_err(|| err.clone());
                                let reject_reply =
                                    build_acp_chat_permission_response(req_id, &params, false);
                                let _ = live.conn.send_frame(reject_reply).await;
                                let cancel_note = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/cancel",
                                    "params": { "sessionId": live.acp_session_id }
                                });
                                let _ = live.conn.send_frame(cancel_note).await;
                                live.conn.terminate().await;
                                return Err(err);
                            }
                            steer_state.reject_ready_with(|| ChatProviderError::Unavailable {
                                reason: "cannot steer while awaiting approval".to_string(),
                                retryable: true,
                            });
                            let outcome = if let Some(ref bridge) = req.approval_bridge {
                                match bridge
                                    .request_approval(ChatApprovalRequest {
                                        action,
                                        summary: summary.clone(),
                                        repository: req.repository.clone(),
                                    })
                                    .await
                                {
                                    None => ApprovalDecision::Unresolved,
                                    Some(mut pending) => {
                                        let card_id = pending.decision_card_id().clone();
                                        let post_reg_cancel = cancel_rx.borrow().clone();
                                        if let Some(reason) = post_reg_cancel {
                                            steer_state.close_with_err(|| {
                                                ChatProviderError::Unavailable {
                                                    reason: "cannot steer an interrupted turn"
                                                        .to_string(),
                                                    retryable: false,
                                                }
                                            });
                                            let _ = bridge
                                                .cancel_approval(
                                                    &card_id,
                                                    "cancelled",
                                                    "approval cancelled because turn was interrupted",
                                                )
                                                .await;
                                            let removed_waiter = pending.take_waiter();
                                            drop(pending);
                                            if removed_waiter {
                                                let _ = event_tx
                                                    .send(ChatTurnEvent::ApprovalResolved {
                                                        decision_card_id: Some(card_id),
                                                        approved: false,
                                                        resolution: "cancelled".to_string(),
                                                        reason: Some(
                                                            "approval cancelled because turn was interrupted"
                                                                .to_string(),
                                                        ),
                                                    })
                                                    .await;
                                            }
                                            let reject_reply = build_acp_chat_permission_response(
                                                req_id, &params, false,
                                            );
                                            let _ = live.conn.send_frame(reject_reply).await;
                                            return Err(graceful_acp_cancel(
                                                &mut live,
                                                prompt_rpc_id,
                                                cancel_grace,
                                                &mut accumulated,
                                                &mut needs_paragraph_break,
                                                &event_tx,
                                                &secret_refs,
                                                reason,
                                            )
                                            .await);
                                        }
                                        let remaining_turn_budget = deadline
                                            .saturating_duration_since(tokio::time::Instant::now());
                                        if remaining_turn_budget.is_zero() {
                                            let err = ChatProviderError::Unavailable {
                                                reason: format!(
                                                    "{} ACP chat turn timed out waiting for approval",
                                                    self.diagnostic_label
                                                ),
                                                retryable: true,
                                            };
                                            steer_state.close_with_err(|| err.clone());
                                            let _ = bridge
                                                .cancel_approval(
                                                    &card_id,
                                                    "timed_out",
                                                    "approval request timed out",
                                                )
                                                .await;
                                            let removed_waiter = pending.take_waiter();
                                            drop(pending);
                                            if removed_waiter {
                                                let _ = event_tx
                                                    .send(ChatTurnEvent::ApprovalResolved {
                                                        decision_card_id: Some(card_id),
                                                        approved: false,
                                                        resolution: "timed_out".to_string(),
                                                        reason: Some(
                                                            "approval request timed out"
                                                                .to_string(),
                                                        ),
                                                    })
                                                    .await;
                                            }
                                            let reject_reply = build_acp_chat_permission_response(
                                                req_id, &params, false,
                                            );
                                            let _ = live.conn.send_frame(reject_reply).await;
                                            let cancel_note = json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/cancel",
                                                "params": { "sessionId": live.acp_session_id }
                                            });
                                            let _ = live.conn.send_frame(cancel_note).await;
                                            live.conn.terminate().await;
                                            return Err(err);
                                        }
                                        waited_on_approval_bridge = true;
                                        approval_bridge_card_id = Some(card_id.clone());
                                        suspended_turn_budget = Some(remaining_turn_budget);
                                        let appr_deadline = approval_timeout
                                            .map(|d| tokio::time::Instant::now() + d);
                                        enum AcpApprovalWaitOutcome {
                                            Decided(bool),
                                            TimedOut,
                                            Interrupted(String),
                                            TransportClosed(ChatProviderError),
                                        }
                                        let wait_outcome = loop {
                                            if let Some(reason) = cancel_rx.borrow().clone() {
                                                break AcpApprovalWaitOutcome::Interrupted(reason);
                                            }
                                            steer_state.reject_ready_with(|| {
                                                ChatProviderError::Unavailable {
                                                    reason: "cannot steer while awaiting approval"
                                                        .to_string(),
                                                    retryable: true,
                                                }
                                            });
                                            if appr_deadline
                                                .is_some_and(|dl| tokio::time::Instant::now() >= dl)
                                            {
                                                break AcpApprovalWaitOutcome::TimedOut;
                                            }
                                            let approval_sleep = async {
                                                match appr_deadline {
                                                    Some(dl) => tokio::time::sleep_until(dl).await,
                                                    None => std::future::pending::<()>().await,
                                                }
                                            };
                                            tokio::select! {
                                                _ = cancel_rx.changed() => {
                                                    let reason = cancel_rx
                                                        .borrow()
                                                        .clone()
                                                        .unwrap_or_else(|| "interrupted by owner".to_string());
                                                    break AcpApprovalWaitOutcome::Interrupted(reason);
                                                }
                                                Some(cmd) = steer_state.rx.recv() => {
                                                    let _ = cmd.ack.send(Err(ChatProviderError::Unavailable {
                                                        reason: "cannot steer while awaiting approval".to_string(),
                                                        retryable: true,
                                                    }));
                                                }
                                                res = pending.receiver_mut() => {
                                                    match res {
                                                        Ok(ChatApprovalDecision::Approved { .. }) => {
                                                            break AcpApprovalWaitOutcome::Decided(true);
                                                        }
                                                        Ok(ChatApprovalDecision::Rejected { .. })
                                                        | Err(_) => {
                                                            break AcpApprovalWaitOutcome::Decided(false);
                                                        }
                                                    }
                                                }
                                                _ = approval_sleep => {
                                                    break AcpApprovalWaitOutcome::TimedOut;
                                                }
                                                child_res = live.conn.recv_frame() => {
                                                    match child_res {
                                                        Ok(Some(extra_frame)) => {
                                                            let frame_bytes = serde_json::to_vec(&extra_frame)
                                                                .map(|v| v.len())
                                                                .unwrap_or(0);
                                                            if buffered_acp_frames.len() >= MAX_PAUSED_BUFFERED_FRAMES
                                                                || buffered_acp_bytes.saturating_add(frame_bytes)
                                                                    > MAX_PAUSED_BUFFERED_BYTES
                                                            {
                                                                break AcpApprovalWaitOutcome::TransportClosed(
                                                                    ChatProviderError::Unavailable {
                                                                        reason: format!("{} ACP buffered frame/byte limit exceeded while awaiting approval", self.diagnostic_label),
                                                                        retryable: true,
                                                                    },
                                                                );
                                                            }
                                                            buffered_acp_bytes =
                                                                buffered_acp_bytes.saturating_add(frame_bytes);
                                                            buffered_acp_frames.push_back((extra_frame, frame_bytes));
                                                        }
                                                        Ok(None) => {
                                                            break AcpApprovalWaitOutcome::TransportClosed(
                                                                ChatProviderError::Unavailable {
                                                                    reason: format!("{} ACP process closed while awaiting approval", self.diagnostic_label),
                                                                    retryable: true,
                                                                },
                                                            );
                                                        }
                                                        Err(err) => {
                                                            break AcpApprovalWaitOutcome::TransportClosed(err);
                                                        }
                                                    }
                                                }
                                            }
                                        };
                                        match wait_outcome {
                                            AcpApprovalWaitOutcome::Decided(approved) => {
                                                let _ = pending.take_waiter();
                                                drop(pending);
                                                if approved {
                                                    ApprovalDecision::Approved
                                                } else {
                                                    ApprovalDecision::Rejected
                                                }
                                            }
                                            AcpApprovalWaitOutcome::Interrupted(reason) => {
                                                steer_state.close_with_err(|| {
                                                    ChatProviderError::Unavailable {
                                                        reason: "cannot steer an interrupted turn"
                                                            .to_string(),
                                                        retryable: false,
                                                    }
                                                });
                                                let _ = bridge
                                                    .cancel_approval(
                                                        &card_id,
                                                        "cancelled",
                                                        "approval cancelled because turn was interrupted",
                                                    )
                                                    .await;
                                                let removed_waiter = pending.take_waiter();
                                                drop(pending);
                                                if removed_waiter {
                                                    let _ = event_tx
                                                        .send(ChatTurnEvent::ApprovalResolved {
                                                            decision_card_id: Some(card_id),
                                                            approved: false,
                                                            resolution: "cancelled".to_string(),
                                                            reason: Some(
                                                                "approval cancelled because turn was interrupted"
                                                                    .to_string(),
                                                            ),
                                                        })
                                                        .await;
                                                }
                                                let reject_reply =
                                                    build_acp_chat_permission_response(
                                                        req_id, &params, false,
                                                    );
                                                let _ = live.conn.send_frame(reject_reply).await;
                                                return Err(graceful_acp_cancel(
                                                    &mut live,
                                                    prompt_rpc_id,
                                                    cancel_grace,
                                                    &mut accumulated,
                                                    &mut needs_paragraph_break,
                                                    &event_tx,
                                                    &secret_refs,
                                                    reason,
                                                )
                                                .await);
                                            }
                                            AcpApprovalWaitOutcome::TransportClosed(err) => {
                                                steer_state.close_with_err(|| err.clone());
                                                let _ = bridge
                                                    .cancel_approval(
                                                        &card_id,
                                                        "cancelled",
                                                        "approval cancelled because ACP process closed",
                                                    )
                                                    .await;
                                                let removed_waiter = pending.take_waiter();
                                                drop(pending);
                                                if removed_waiter {
                                                    let _ = event_tx
                                                        .send(ChatTurnEvent::ApprovalResolved {
                                                            decision_card_id: Some(card_id),
                                                            approved: false,
                                                            resolution: "cancelled".to_string(),
                                                            reason: Some(
                                                                "approval cancelled because ACP process closed"
                                                                    .to_string(),
                                                            ),
                                                        })
                                                        .await;
                                                }
                                                live.conn.terminate().await;
                                                return Err(err);
                                            }
                                            AcpApprovalWaitOutcome::TimedOut => {
                                                // Use DB CAS (`cancel_approval`) as the single source
                                                // of truth: drain on `AlreadyResolved`, or on `Failed`
                                                // when `!pending.take_waiter()` proves the owner
                                                // resolution already claimed the waiter in-flight.
                                                let cancel_outcome = bridge
                                                    .cancel_approval(
                                                        &card_id,
                                                        "timed_out",
                                                        "approval request timed out",
                                                    )
                                                    .await;
                                                let (removed_early, should_drain) =
                                                    match cancel_outcome {
                                                        CancelApprovalOutcome::AlreadyResolved => {
                                                            (None, true)
                                                        }
                                                        CancelApprovalOutcome::Failed => {
                                                            let removed = pending.take_waiter();
                                                            (Some(removed), !removed)
                                                        }
                                                        CancelApprovalOutcome::Cancelled => {
                                                            (Some(pending.take_waiter()), false)
                                                        }
                                                    };
                                                let mut interrupted_during_drain: Option<String> =
                                                    None;
                                                let owner_decision = if should_drain {
                                                    let drain_deadline =
                                                        if suspended_turn_budget.is_some() {
                                                            tokio::time::Instant::now()
                                                                + Duration::from_secs(10)
                                                        } else {
                                                            (tokio::time::Instant::now()
                                                                + Duration::from_secs(10))
                                                            .min(deadline)
                                                        };
                                                    loop {
                                                        let wait = drain_deadline
                                                            .saturating_duration_since(
                                                                tokio::time::Instant::now(),
                                                            );
                                                        if wait.is_zero() {
                                                            break None;
                                                        }
                                                        tokio::select! {
                                                            _ = cancel_rx.changed() => {
                                                                let reason = cancel_rx
                                                                    .borrow()
                                                                    .clone()
                                                                    .unwrap_or_else(|| "interrupted by owner".to_string());
                                                                interrupted_during_drain = Some(reason);
                                                                break None;
                                                            }
                                                            Some(cmd) = steer_state.rx.recv() => {
                                                                let _ = cmd.ack.send(Err(ChatProviderError::Unavailable {
                                                                    reason: "cannot steer while awaiting approval".to_string(),
                                                                    retryable: true,
                                                                }));
                                                            }
                                                            res = timeout(wait, pending.receiver_mut()) => {
                                                                break res.ok().and_then(Result::ok);
                                                            }
                                                        }
                                                    }
                                                } else {
                                                    None
                                                };
                                                let removed_waiter = removed_early
                                                    .unwrap_or_else(|| pending.take_waiter());
                                                drop(pending);
                                                if let Some(reason) = interrupted_during_drain {
                                                    steer_state.close_with_err(|| {
                                                        ChatProviderError::Unavailable {
                                                            reason:
                                                                "cannot steer an interrupted turn"
                                                                    .to_string(),
                                                            retryable: false,
                                                        }
                                                    });
                                                    if removed_waiter {
                                                        let _ = event_tx
                                                            .send(ChatTurnEvent::ApprovalResolved {
                                                                decision_card_id: Some(card_id),
                                                                approved: false,
                                                                resolution: "cancelled".to_string(),
                                                                reason: Some(
                                                                    "approval cancelled because turn was interrupted"
                                                                        .to_string(),
                                                                ),
                                                            })
                                                            .await;
                                                    }
                                                    let reject_reply =
                                                        build_acp_chat_permission_response(
                                                            req_id, &params, false,
                                                        );
                                                    let _ =
                                                        live.conn.send_frame(reject_reply).await;
                                                    return Err(graceful_acp_cancel(
                                                        &mut live,
                                                        prompt_rpc_id,
                                                        cancel_grace,
                                                        &mut accumulated,
                                                        &mut needs_paragraph_break,
                                                        &event_tx,
                                                        &secret_refs,
                                                        reason,
                                                    )
                                                    .await);
                                                }
                                                let within_turn_deadline = suspended_turn_budget
                                                    .is_some()
                                                    || tokio::time::Instant::now() < deadline;
                                                if let Some(decision) = owner_decision
                                                    && within_turn_deadline
                                                {
                                                    if decision.is_approved() {
                                                        ApprovalDecision::Approved
                                                    } else {
                                                        ApprovalDecision::Rejected
                                                    }
                                                } else {
                                                    if removed_waiter {
                                                        let _ = event_tx
                                                            .send(ChatTurnEvent::ApprovalResolved {
                                                                decision_card_id: Some(card_id),
                                                                approved: false,
                                                                resolution: "timed_out".to_string(),
                                                                reason: Some(
                                                                    "approval request timed out"
                                                                        .to_string(),
                                                                ),
                                                            })
                                                            .await;
                                                    }
                                                    let turn_budget_exhausted =
                                                        match suspended_turn_budget {
                                                            Some(rem) => rem.is_zero(),
                                                            None => {
                                                                tokio::time::Instant::now()
                                                                    >= deadline
                                                            }
                                                        };
                                                    if turn_budget_exhausted {
                                                        let err = ChatProviderError::Unavailable {
                                                            reason: format!(
                                                                "{} ACP chat turn timed out waiting for approval",
                                                                self.diagnostic_label
                                                            ),
                                                            retryable: true,
                                                        };
                                                        steer_state.close_with_err(|| err.clone());
                                                        let reject_reply =
                                                            build_acp_chat_permission_response(
                                                                req_id, &params, false,
                                                            );
                                                        let _ = live
                                                            .conn
                                                            .send_frame(reject_reply)
                                                            .await;
                                                        let cancel_note = json!({
                                                            "jsonrpc": "2.0",
                                                            "method": "session/cancel",
                                                            "params": { "sessionId": live.acp_session_id }
                                                        });
                                                        let _ =
                                                            live.conn.send_frame(cancel_note).await;
                                                        live.conn.terminate().await;
                                                        return Err(err);
                                                    }
                                                    ApprovalDecision::Unresolved
                                                }
                                            }
                                        }
                                    }
                                }
                            } else {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalRequested {
                                        decision_card_id: None,
                                        action,
                                        summary,
                                        repository: req.repository.clone(),
                                    })
                                    .await;
                                ApprovalDecision::Unresolved
                            };
                            (None, Some(outcome))
                        }
                    };
                    let mut lease_lost_on_resume = false;
                    if waited_on_approval_bridge
                        && let Some(ref bridge) = req.approval_bridge
                        && !bridge.on_approval_wait_finished().await
                    {
                        lease_lost_on_resume = true;
                    }
                    let wire_selection = if let Some(selection) = pre_wire_selection {
                        selection
                    } else {
                        let lease_state = if lease_lost_on_resume {
                            LeaseActive::Lost
                        } else {
                            LeaseActive::Active
                        };
                        let final_decision = kernel_acp::decide_acp_permission(
                            kernel_autonomy,
                            kernel_sandbox_mode,
                            op_facts,
                            extracted_options.availability,
                            approval_decision.unwrap_or(ApprovalDecision::Unresolved),
                            lease_state,
                        );
                        if matches!(
                            final_decision,
                            AcpPermissionDecision::Decline {
                                reason: AcpDeclineReason::MissingAllowOnce,
                                ..
                            }
                        ) {
                            let _ = event_tx
                                .send(ChatTurnEvent::ApprovalResolved {
                                    decision_card_id: approval_bridge_card_id,
                                    approved: false,
                                    resolution: "declined_missing_allow_once".to_string(),
                                    reason: Some(format!(
                                        "persistent allow_always grants are not permitted for single-action approvals under {} autonomy",
                                        req.effective_autonomy.as_str()
                                    )),
                                })
                                .await;
                        }
                        final_decision
                            .wire_option()
                            .unwrap_or(PermissionOptionSelection::Cancelled)
                    };
                    let reply = build_acp_chat_permission_response_for_selection(
                        req_id,
                        &extracted_options,
                        wire_selection,
                    );
                    if let Err(err) = live.conn.send_frame(reply).await {
                        steer_state.close_with_err(|| err.clone());
                        live.conn.terminate().await;
                        return Err(err);
                    }
                    if lease_lost_on_resume {
                        steer_state.close_with_err(|| ChatProviderError::Unavailable {
                            reason: "cannot steer an interrupted turn".to_string(),
                            retryable: false,
                        });
                        return Err(graceful_acp_cancel(
                            &mut live,
                            prompt_rpc_id,
                            cancel_grace,
                            &mut accumulated,
                            &mut needs_paragraph_break,
                            &event_tx,
                            &secret_refs,
                            "Turn lease lost when resuming after approval".to_string(),
                        )
                        .await);
                    }
                    if let Some(remaining_budget) = suspended_turn_budget {
                        deadline = tokio::time::Instant::now() + remaining_budget;
                    }
                } else {
                    let unsupported = json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32601,
                            "message": format!("server-to-client method not supported by dispatch acp chat client: {req_method}")
                        }
                    });
                    if let Err(err) = live.conn.send_frame(unsupported).await {
                        steer_state.close_with_err(|| err.clone());
                        live.conn.terminate().await;
                        return Err(err);
                    }
                }
                continue;
            }

            // 2. Client JSON-RPC response (`method` absent, `id == prompt_rpc_id`).
            if frame.get("method").is_none()
                && frame.get("id").and_then(Value::as_u64) == Some(prompt_rpc_id)
            {
                async fn capture_acp_direct_result_text(
                    result: &Value,
                    current_prompt_emitted_delta: &mut bool,
                    accumulated: &mut String,
                    needs_paragraph_break: &mut bool,
                    event_tx: &mpsc::Sender<ChatTurnEvent>,
                    secrets: &[&str],
                ) {
                    if *current_prompt_emitted_delta {
                        return;
                    }
                    let mut direct = result
                        .get("text")
                        .or_else(|| result.get("output"))
                        .and_then(Value::as_str)
                        .map(|s| sanitize_provider_text(s, secrets))
                        .unwrap_or_default();
                    if !direct.is_empty() {
                        if *needs_paragraph_break && !accumulated.is_empty() {
                            let sep = paragraph_break_separator(accumulated, &direct);
                            if !sep.is_empty() {
                                direct = format!("{sep}{direct}");
                            }
                            *needs_paragraph_break = false;
                        }
                        push_bounded_accumulated(accumulated, &direct, DEFAULT_MAX_RESPONSE_BYTES);
                        *current_prompt_emitted_delta = true;
                        let _ = event_tx
                            .send(ChatTurnEvent::DeltaText { delta: direct })
                            .await;
                    }
                }

                let had_steer_cancel = steer_cancel_deadline.is_some();
                steer_state.drain_ready_into_pending();
                steer_state.discard_stale_pending();

                if !steer_state.pending.is_empty() {
                    // Owner Stop ALWAYS wins over any pending steer.
                    let pending_cancel = cancel_rx.borrow().clone();
                    if let Some(reason) = pending_cancel {
                        steer_state.close_with_err(|| ChatProviderError::Unavailable {
                            reason: "cannot steer an interrupted turn".to_string(),
                            retryable: false,
                        });
                        live.conn.terminate().await;
                        let safe_partial = sanitize_provider_text(&accumulated, &secret_refs);
                        return Err(ChatProviderError::Interrupted {
                            partial_text: (!safe_partial.trim().is_empty()).then_some(safe_partial),
                            reason: sanitize_provider_text(&reason, &secret_refs),
                        });
                    }

                    let mut response_was_end_turn = false;
                    let can_dispatch_steer = if let Some(err_val) =
                        frame.get("error").filter(|v| !v.is_null())
                    {
                        if is_acp_prompt_cancelled_error(err_val) {
                            if !had_steer_cancel {
                                steer_state.close_with_err(|| ChatProviderError::TurnNotRunning);
                                live.conn.terminate().await;
                                let safe_partial =
                                    sanitize_provider_text(&accumulated, &secret_refs);
                                let raw_reason =
                                    format!("{} ACP turn cancelled", self.diagnostic_label);
                                return Err(ChatProviderError::Interrupted {
                                    partial_text: (!safe_partial.trim().is_empty())
                                        .then_some(safe_partial),
                                    reason: sanitize_provider_text(&raw_reason, &secret_refs),
                                });
                            }
                            if !live.conn.is_alive() {
                                let err = ChatProviderError::Unavailable {
                                    reason: format!(
                                        "{} ACP process closed before steer prompt dispatch",
                                        self.diagnostic_label
                                    ),
                                    retryable: true,
                                };
                                steer_state.close_with_err(|| err.clone());
                                live.conn.terminate().await;
                                return Err(err);
                            }
                            true
                        } else {
                            let raw = err_val
                                .get("message")
                                .and_then(Value::as_str)
                                .map(str::to_string)
                                .unwrap_or_else(|| err_val.to_string());
                            let err = ChatProviderError::Unavailable {
                                reason: format!(
                                    "{} ACP `session/prompt` error: {}",
                                    self.diagnostic_label,
                                    sanitize_provider_text(&raw, &secret_refs)
                                ),
                                retryable: true,
                            };
                            steer_state.close_with_err(|| err.clone());
                            live.conn.terminate().await;
                            return Err(err);
                        }
                    } else {
                        let result = frame.get("result").cloned().unwrap_or_else(|| json!({}));
                        let stop_reason = result
                            .get("stopReason")
                            .and_then(Value::as_str)
                            .unwrap_or("end_turn");
                        match stop_reason {
                            "cancelled" => {
                                if !had_steer_cancel {
                                    steer_state
                                        .close_with_err(|| ChatProviderError::TurnNotRunning);
                                    live.conn.terminate().await;
                                    let safe_partial =
                                        sanitize_provider_text(&accumulated, &secret_refs);
                                    let raw_reason =
                                        format!("{} ACP turn cancelled", self.diagnostic_label);
                                    return Err(ChatProviderError::Interrupted {
                                        partial_text: (!safe_partial.trim().is_empty())
                                            .then_some(safe_partial),
                                        reason: sanitize_provider_text(&raw_reason, &secret_refs),
                                    });
                                }
                                if !live.conn.is_alive() {
                                    let err = ChatProviderError::Unavailable {
                                        reason: format!(
                                            "{} ACP process closed before steer prompt dispatch",
                                            self.diagnostic_label
                                        ),
                                        retryable: true,
                                    };
                                    steer_state.close_with_err(|| err.clone());
                                    live.conn.terminate().await;
                                    return Err(err);
                                }
                                capture_acp_direct_result_text(
                                    &result,
                                    &mut current_prompt_emitted_delta,
                                    &mut accumulated,
                                    &mut needs_paragraph_break,
                                    &event_tx,
                                    &secret_refs,
                                )
                                .await;
                                true
                            }
                            "end_turn" => {
                                response_was_end_turn = true;
                                capture_acp_direct_result_text(
                                    &result,
                                    &mut current_prompt_emitted_delta,
                                    &mut accumulated,
                                    &mut needs_paragraph_break,
                                    &event_tx,
                                    &secret_refs,
                                )
                                .await;
                                if let Some(used_tokens) =
                                    extract_acp_prompt_result_used_tokens(&result)
                                    && let Some(max_tokens) =
                                        live.context_window_tokens.filter(|&m| m > 0)
                                    && (!emitted_turn_usage
                                        || last_emitted_used_tokens
                                            .is_none_or(|prev| used_tokens > prev))
                                {
                                    emitted_turn_usage = true;
                                    last_emitted_used_tokens = Some(used_tokens);
                                    let _ = event_tx
                                        .send(ChatTurnEvent::ContextUsageUpdated {
                                            used_tokens,
                                            max_tokens,
                                        })
                                        .await;
                                }
                                true
                            }
                            "refusal" => {
                                let err = ChatProviderError::Unavailable {
                                    reason: format!("{} ACP refused prompt", self.diagnostic_label),
                                    retryable: false,
                                };
                                steer_state.close_with_err(|| err.clone());
                                live.conn.terminate().await;
                                return Err(err);
                            }
                            other => {
                                let err = ChatProviderError::Unavailable {
                                    reason: format!(
                                        "{} ACP returned unexpected stopReason `{}`",
                                        self.diagnostic_label,
                                        sanitize_provider_text(other, &secret_refs)
                                    ),
                                    retryable: true,
                                };
                                steer_state.close_with_err(|| err.clone());
                                live.conn.terminate().await;
                                return Err(err);
                            }
                        }
                    };

                    if can_dispatch_steer {
                        // Re-check Owner Stop immediately after any awaited `event_tx.send(...)`
                        // and right before dispatching the replacement `session/prompt`.
                        let post_send_cancel = cancel_rx.borrow().clone();
                        if let Some(reason) = post_send_cancel {
                            steer_state.close_with_err(|| ChatProviderError::Unavailable {
                                reason: "cannot steer an interrupted turn".to_string(),
                                retryable: false,
                            });
                            live.conn.terminate().await;
                            let safe_partial = sanitize_provider_text(&accumulated, &secret_refs);
                            return Err(ChatProviderError::Interrupted {
                                partial_text: (!safe_partial.trim().is_empty())
                                    .then_some(safe_partial),
                                reason: sanitize_provider_text(&reason, &secret_refs),
                            });
                        }
                        steer_state.drain_ready_into_pending();
                        steer_state.discard_stale_pending();
                        let drained: Vec<AcpSteerCmd> = steer_state.pending.drain(..).collect();
                        if drained.is_empty() {
                            if !response_was_end_turn {
                                let err = ChatProviderError::Unavailable {
                                    reason: format!(
                                        "{} ACP steer expired before prompt dispatch",
                                        self.diagnostic_label
                                    ),
                                    retryable: true,
                                };
                                steer_state.close_with_err(|| err.clone());
                                live.conn.terminate().await;
                                return Err(err);
                            }
                            // All pending steers expired while awaiting event emission and the
                            // prompt completed cleanly: fall through to finish as `end_turn`.
                        } else {
                            let remaining =
                                deadline.saturating_duration_since(tokio::time::Instant::now());
                            if remaining.is_zero() {
                                let err = ChatProviderError::Unavailable {
                                    reason: format!(
                                        "{} ACP chat turn timed out",
                                        self.diagnostic_label
                                    ),
                                    retryable: true,
                                };
                                for cmd in drained {
                                    let _ = cmd.ack.send(Err(err.clone()));
                                }
                                steer_state.close_with_err(|| err.clone());
                                live.conn.terminate().await;
                                return Err(err);
                            }
                            if !live.conn.is_alive() {
                                if response_was_end_turn && !had_steer_cancel {
                                    for cmd in drained {
                                        let _ =
                                            cmd.ack.send(Err(ChatProviderError::TurnNotRunning));
                                    }
                                    steer_state
                                        .close_with_err(|| ChatProviderError::TurnNotRunning);
                                    // Fall through to complete the already-finished `"end_turn"`
                                    // cleanly without dispatching a replacement prompt.
                                } else {
                                    let err = ChatProviderError::Unavailable {
                                        reason: format!(
                                            "{} ACP process closed before steer prompt dispatch",
                                            self.diagnostic_label
                                        ),
                                        retryable: true,
                                    };
                                    for cmd in drained {
                                        let _ = cmd.ack.send(Err(err.clone()));
                                    }
                                    steer_state.close_with_err(|| err.clone());
                                    live.conn.terminate().await;
                                    return Err(err);
                                }
                            } else {
                                let combined_guidance = drained
                                    .iter()
                                    .map(|c| c.guidance.as_str())
                                    .collect::<Vec<_>>()
                                    .join("\n\n");
                                retire_all_cursor_tool_calls(&mut tracked_cursor_tool_calls);
                                active_tool_names.clear();
                                active_subagents.clear();
                                needs_paragraph_break = !accumulated.is_empty();
                                current_prompt_emitted_delta = false;
                                prompt_rpc_id = live.next_rpc_id;
                                live.next_rpc_id += 1;
                                let steer_prompt_msg = json!({
                                    "jsonrpc": "2.0",
                                    "id": prompt_rpc_id,
                                    "method": "session/prompt",
                                    "params": {
                                        "sessionId": live.acp_session_id,
                                        "prompt": [
                                            {
                                                "type": "text",
                                                "text": combined_guidance,
                                            }
                                        ]
                                    }
                                });
                                steer_cancel_deadline = None;
                                if let Err(err) = live.conn.send_frame(steer_prompt_msg).await {
                                    for cmd in drained {
                                        let _ = cmd.ack.send(Err(err.clone()));
                                    }
                                    steer_state.close_with_err(|| err.clone());
                                    live.conn.terminate().await;
                                    return Err(err);
                                }
                                for cmd in drained {
                                    let _ = cmd.ack.send(Ok(()));
                                }
                                continue;
                            }
                        }
                    }
                }

                if let Some(err_val) = frame.get("error").filter(|v| !v.is_null()) {
                    if is_acp_prompt_cancelled_error(err_val) {
                        let cancel_reason = cancel_rx.borrow().clone();
                        if let Some(reason) = cancel_reason {
                            steer_state.close_with_err(|| ChatProviderError::Unavailable {
                                reason: "cannot steer an interrupted turn".to_string(),
                                retryable: false,
                            });
                            live.conn.terminate().await;
                            let safe_partial = sanitize_provider_text(&accumulated, &secret_refs);
                            return Err(ChatProviderError::Interrupted {
                                partial_text: (!safe_partial.trim().is_empty())
                                    .then_some(safe_partial),
                                reason: sanitize_provider_text(&reason, &secret_refs),
                            });
                        }
                        if had_steer_cancel {
                            let err = ChatProviderError::Unavailable {
                                reason: format!(
                                    "{} ACP steer expired before prompt dispatch",
                                    self.diagnostic_label
                                ),
                                retryable: true,
                            };
                            steer_state.close_with_err(|| err.clone());
                            live.conn.terminate().await;
                            return Err(err);
                        }
                        steer_state.close_with_err(|| ChatProviderError::TurnNotRunning);
                        live.conn.terminate().await;
                        let safe_partial = sanitize_provider_text(&accumulated, &secret_refs);
                        let raw_reason = format!("{} ACP turn cancelled", self.diagnostic_label);
                        return Err(ChatProviderError::Interrupted {
                            partial_text: (!safe_partial.trim().is_empty()).then_some(safe_partial),
                            reason: sanitize_provider_text(&raw_reason, &secret_refs),
                        });
                    }
                    let raw = err_val
                        .get("message")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| err_val.to_string());
                    let err = ChatProviderError::Unavailable {
                        reason: format!(
                            "{} ACP `session/prompt` error: {}",
                            self.diagnostic_label,
                            sanitize_provider_text(&raw, &secret_refs)
                        ),
                        retryable: true,
                    };
                    steer_state.close_with_err(|| err.clone());
                    live.conn.terminate().await;
                    return Err(err);
                }
                let result = frame.get("result").cloned().unwrap_or_else(|| json!({}));
                let stop_reason = result
                    .get("stopReason")
                    .and_then(Value::as_str)
                    .unwrap_or("end_turn");
                match stop_reason {
                    "end_turn" => {
                        capture_acp_direct_result_text(
                            &result,
                            &mut current_prompt_emitted_delta,
                            &mut accumulated,
                            &mut needs_paragraph_break,
                            &event_tx,
                            &secret_refs,
                        )
                        .await;
                        // Re-sanitize the assembled buffer so secrets split across chunk
                        // boundaries are always redacted.
                        let resolved_text = sanitize_provider_text(&accumulated, &secret_refs);
                        if let Some(used_tokens) = extract_acp_prompt_result_used_tokens(&result)
                            && let Some(max_tokens) = live.context_window_tokens.filter(|&m| m > 0)
                            && (!emitted_turn_usage
                                || last_emitted_used_tokens.is_none_or(|prev| used_tokens > prev))
                        {
                            let _ = event_tx
                                .send(ChatTurnEvent::ContextUsageUpdated {
                                    used_tokens,
                                    max_tokens,
                                })
                                .await;
                        }
                        let final_model = result
                            .get("model")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(|m| sanitize_provider_text(m, &secret_refs))
                            .or_else(|| actual_model.clone())
                            .or(req.model);
                        let new_handle = json!({
                            "provider": self.handle_provider_tag,
                            "session_id": live.acp_session_id,
                            "cwd": effective_handle_cwd,
                            "has_mcp": desired_has_mcp,
                            "autonomy": req.effective_autonomy.as_str(),
                            "model": final_model,
                        });
                        // Wipe the per-turn MCP token file to 0 bytes BEFORE returning the live
                        // process to the pool so idle `dispatch-mcp` processes never hold valid
                        // credentials on disk between turns. Fail closed: if wiping fails, never
                        // return the session to the pool and terminate it immediately.
                        let token_cleared_ok = if let Some(guard) = active_mcp_token_guard.take() {
                            match guard.clear_and_disarm() {
                                Ok(()) => true,
                                Err(err) => {
                                    tracing::warn!(
                                        provider = self.diagnostic_label,
                                        error_kind = ?err.kind(),
                                        "failed to clear ACP MCP token file after turn; terminating session instead of pooling"
                                    );
                                    false
                                }
                            }
                        } else {
                            true
                        };
                        let can_pool = token_cleared_ok
                            && !had_steer_cancel
                            && !is_comms_room_scoped_turn
                            && (!desired_has_mcp
                                || (mcp_supports_dynamic_token_file
                                    && live.mcp_token_file.is_some()))
                            && live.conn.is_alive();
                        if can_pool {
                            self.return_to_pool(session_pool_key, live, turn_pool_epoch)
                                .await;
                        } else {
                            live.conn.terminate().await;
                        }
                        return Ok(ChatProviderTurnOutput {
                            new_handle: Some(new_handle),
                            final_text: (!resolved_text.trim().is_empty()).then_some(resolved_text),
                            model: final_model,
                            interrupted: false,
                        });
                    }
                    "cancelled" => {
                        let cancel_reason = cancel_rx.borrow().clone();
                        if let Some(reason) = cancel_reason {
                            steer_state.close_with_err(|| ChatProviderError::Unavailable {
                                reason: "cannot steer an interrupted turn".to_string(),
                                retryable: false,
                            });
                            live.conn.terminate().await;
                            let safe_partial = sanitize_provider_text(&accumulated, &secret_refs);
                            return Err(ChatProviderError::Interrupted {
                                partial_text: (!safe_partial.trim().is_empty())
                                    .then_some(safe_partial),
                                reason: sanitize_provider_text(&reason, &secret_refs),
                            });
                        }
                        if had_steer_cancel {
                            let err = ChatProviderError::Unavailable {
                                reason: format!(
                                    "{} ACP steer expired before prompt dispatch",
                                    self.diagnostic_label
                                ),
                                retryable: true,
                            };
                            steer_state.close_with_err(|| err.clone());
                            live.conn.terminate().await;
                            return Err(err);
                        }
                        steer_state.close_with_err(|| ChatProviderError::TurnNotRunning);
                        live.conn.terminate().await;
                        let safe_partial = sanitize_provider_text(&accumulated, &secret_refs);
                        let raw_reason = format!("{} ACP turn cancelled", self.diagnostic_label);
                        return Err(ChatProviderError::Interrupted {
                            partial_text: (!safe_partial.trim().is_empty()).then_some(safe_partial),
                            reason: sanitize_provider_text(&raw_reason, &secret_refs),
                        });
                    }
                    "refusal" => {
                        let err = ChatProviderError::Unavailable {
                            reason: format!("{} ACP refused prompt", self.diagnostic_label),
                            retryable: false,
                        };
                        steer_state.close_with_err(|| err.clone());
                        live.conn.terminate().await;
                        return Err(err);
                    }
                    other => {
                        let err = ChatProviderError::Unavailable {
                            reason: format!(
                                "{} ACP returned unexpected stopReason `{}`",
                                self.diagnostic_label,
                                sanitize_provider_text(other, &secret_refs)
                            ),
                            retryable: true,
                        };
                        steer_state.close_with_err(|| err.clone());
                        live.conn.terminate().await;
                        return Err(err);
                    }
                }
            }

            // 3. Notifications (`method` present, no non-null `id`).
            if let Some(method) = frame.get("method").and_then(Value::as_str) {
                let params = frame.get("params").cloned().unwrap_or_else(|| json!({}));
                if method == "session/update"
                    && let Some(update) = params.get("update")
                {
                    if self.runtime_kind == RuntimeKind::CursorCloud {
                        record_cursor_acp_tool_call_update(
                            &params,
                            &live.acp_session_id,
                            &mut tracked_cursor_tool_calls,
                        );
                    }
                    if let Some(kind) = update.get("sessionUpdate").and_then(Value::as_str)
                        && matches!(
                            kind,
                            "tool_call" | "tool_call_update" | "agent_thought_chunk" | "plan"
                        )
                        && !accumulated.is_empty()
                    {
                        needs_paragraph_break = true;
                    }
                    if let Some(updated_model) = extract_acp_update_model(update) {
                        let clean = sanitize_provider_text(&updated_model, &secret_refs);
                        let keep_existing_parameterized = live
                            .active_model
                            .as_deref()
                            .map(|active| {
                                let (active_base, active_params) =
                                    crate::hosts::parse_parameterized_model_id(active);
                                !active_params.is_empty() && active_base == clean
                            })
                            .unwrap_or(false);
                        if !keep_existing_parameterized {
                            actual_model = Some(clean.clone());
                            live.active_model = Some(clean);
                        }
                    }
                    if let Some(updated_mode) = extract_acp_update_mode(update) {
                        live.active_mode =
                            Some(sanitize_provider_text(&updated_mode, &secret_refs));
                    }
                }
                if let Some(raw_ev) = normalize_acp_notification_with_state_and_secrets(
                    method,
                    &params,
                    &mut active_subagents,
                    &mut active_tool_names,
                    &secret_refs,
                ) {
                    match sanitize_provider_event(raw_ev, &secret_refs) {
                        ChatTurnEvent::DeltaText { mut delta } => {
                            if !delta.is_empty() {
                                if needs_paragraph_break {
                                    let sep = paragraph_break_separator(&accumulated, &delta);
                                    if !sep.is_empty() {
                                        delta = format!("{sep}{delta}");
                                    }
                                    needs_paragraph_break = false;
                                }
                                push_bounded_accumulated(
                                    &mut accumulated,
                                    &delta,
                                    DEFAULT_MAX_RESPONSE_BYTES,
                                );
                                current_prompt_emitted_delta = true;
                                let _ = event_tx.send(ChatTurnEvent::DeltaText { delta }).await;
                            }
                        }
                        ChatTurnEvent::ContextUsageUpdated {
                            used_tokens,
                            max_tokens,
                        } => {
                            if max_tokens > 0 {
                                live.context_window_tokens = Some(max_tokens);
                                emitted_turn_usage = true;
                                last_emitted_used_tokens = Some(used_tokens);
                                let _ = event_tx
                                    .send(ChatTurnEvent::ContextUsageUpdated {
                                        used_tokens,
                                        max_tokens,
                                    })
                                    .await;
                            }
                        }
                        sanitized_ev => {
                            if matches!(
                                sanitized_ev,
                                ChatTurnEvent::ToolCallStarted { .. }
                                    | ChatTurnEvent::ToolCallCompleted { .. }
                                    | ChatTurnEvent::SubAgentUpdated { .. }
                            ) && !accumulated.is_empty()
                            {
                                needs_paragraph_break = true;
                            }
                            let _ = event_tx.send(sanitized_ev).await;
                        }
                    }
                }
            }
        }
    }

    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        let trimmed = guidance.trim();
        if trimmed.is_empty() {
            return Err(ChatProviderError::Unavailable {
                reason: "steer guidance must not be empty".to_string(),
                retryable: false,
            });
        }
        let wait = self
            .steer_cancel_timeout
            .saturating_add(Duration::from_secs(5));
        let tx = {
            let map = self.active_steers.lock().unwrap_or_else(|e| e.into_inner());
            map.get(&(session_id.clone(), turn_id.clone())).cloned()
        };
        let Some(tx) = tx else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        let (ack_tx, ack_rx) = oneshot::channel();
        tx.send(AcpSteerCmd {
            guidance: trimmed.to_string(),
            ack: ack_tx,
        })
        .map_err(|_| ChatProviderError::TurnNotRunning)?;
        timeout(wait, ack_rx)
            .await
            .map_err(|_| ChatProviderError::Unavailable {
                reason: format!("{} ACP steer ack timed out", self.diagnostic_label),
                retryable: true,
            })?
            .map_err(|_| ChatProviderError::TurnNotRunning)?
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        let tx = {
            let map = self
                .active_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.get(&(session_id.clone(), turn_id.clone())).cloned()
        };
        let Some(tx) = tx else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        let clean_reason = if reason.trim().is_empty() {
            "interrupted by owner".to_string()
        } else {
            reason.trim().to_string()
        };
        let _ = tx.send(Some(clean_reason));
        Ok(())
    }

    async fn evict_session(&self, org_id: &OrgId, session_id: &ChatSessionId) {
        let evicted = {
            let mut pool = self.live_sessions.lock().unwrap_or_else(|e| e.into_inner());
            pool.remove(&(org_id.clone(), session_id.clone()))
        };
        if let Some(mut live) = evicted {
            live.conn.terminate().await;
        }
    }

    async fn evict_all_sessions(&self) {
        let evicted: Vec<LiveAcpSession> = {
            let mut pool = self.live_sessions.lock().unwrap_or_else(|e| e.into_inner());
            self.pool_closed.store(true, Ordering::Release);
            self.pool_epoch.fetch_add(1, Ordering::AcqRel);
            pool.drain().map(|(_, s)| s).collect()
        };
        self.sweep_shutdown.notify_one();
        for mut live in evicted {
            live.conn.terminate().await;
        }
        let _ = self.sweep_teardown_lock.lock().await;
    }
}

impl Drop for AcpChatProvider {
    fn drop(&mut self) {
        let sessions: Vec<LiveAcpSession> = {
            let mut pool = self.live_sessions.lock().unwrap_or_else(|e| e.into_inner());
            pool.drain().map(|(_, s)| s).collect()
        };
        drop(sessions);
        self.sweep_shutdown.notify_one();
    }
}

/// First-class persistent streaming Antigravity ACP v1 stdio chat harness provider (`agy acp --stdio`),
/// backed by the shared generic [`AcpChatProvider`].
#[derive(Debug)]
pub struct AntigravityChatProvider(AcpChatProvider);

impl AntigravityChatProvider {
    pub const CAPABILITIES: HarnessCapabilities = AcpChatProvider::CAPABILITIES;

    pub fn unconfigured() -> Self {
        Self(AcpChatProvider::antigravity_unconfigured())
    }

    pub fn new(config: AcpHarnessConfig) -> Result<Self, ChatProviderError> {
        Ok(Self(AcpChatProvider::antigravity(config)?))
    }

    /// Constructs a configured [`AntigravityChatProvider`] backed by a custom [`AcpChatTransport`]
    /// (for deterministic in-process mock testing without spawning an external `agy` binary).
    pub fn with_transport(config: AcpHarnessConfig, transport: Arc<dyn AcpChatTransport>) -> Self {
        Self(AcpChatProvider::antigravity_with_transport(
            config, transport,
        ))
    }

    /// Overrides the `dispatch-mcp` binary name/path injected into ACP `mcpServers` entries.
    pub fn with_mcp_bin(self, bin: impl Into<String>) -> Self {
        Self(self.0.with_mcp_bin(bin))
    }

    /// Overrides the maximum number of pooled idle non-MCP ACP sessions (for bounded memory/FD
    /// hygiene and deterministic LRU eviction tests).
    pub fn with_pool_limits(self, max_sessions: usize, idle_ttl: Duration) -> Self {
        Self(self.0.with_pool_limits(max_sessions, idle_ttl))
    }
}

#[async_trait]
impl HarnessProvider for AntigravityChatProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        self.0.runtime_kind()
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        self.0.descriptor()
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        self.0.run_turn(req, event_tx).await
    }

    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        self.0.steer_turn(session_id, turn_id, guidance).await
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        self.0.interrupt_turn(session_id, turn_id, reason).await
    }

    async fn evict_session(&self, org_id: &OrgId, session_id: &ChatSessionId) {
        self.0.evict_session(org_id, session_id).await;
    }

    async fn evict_all_sessions(&self) {
        self.0.evict_all_sessions().await;
    }
}

// ---------------------------------------------------------------------------
// 2. Codex App-Server v2 WebSocket Chat Provider
// ---------------------------------------------------------------------------

enum CodexControlCmd {
    Steer {
        guidance: String,
        ack: oneshot::Sender<Result<(), ChatProviderError>>,
    },
    Interrupt {
        reason: String,
        ack: oneshot::Sender<Result<(), ChatProviderError>>,
    },
}

impl CodexControlCmd {
    /// Returns `true` ONLY for a `Steer` whose caller has already dropped its ack receiver.
    /// Never skips `Interrupt` commands so owner cancellations are always dispatched even if the
    /// HTTP caller disconnected or its ack wait timed out.
    fn is_stale_steer(&self) -> bool {
        matches!(self, Self::Steer { ack, .. } if ack.is_closed())
    }
}

async fn send_codex_json<S>(
    ws: &mut S,
    payload: &Value,
    wait: Duration,
    secrets: &[&str],
) -> Result<(), ChatProviderError>
where
    S: SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    timeout(wait, ws.send(Message::Text(payload.to_string().into())))
        .await
        .map_err(|_| ChatProviderError::Unavailable {
            reason: "timed out sending message to codex app-server".to_string(),
            retryable: true,
        })?
        .map_err(|err| ChatProviderError::Unavailable {
            reason: redact_secrets(&err.to_string(), secrets),
            retryable: true,
        })
}

fn build_codex_mcp_config(
    cfg: &CodexAdapterConfig,
    bridge: &McpBridgeConfig,
    effective_autonomy: ChatAutonomyMode,
) -> Value {
    let mut env_obj = serde_json::Map::new();
    for (k, v) in &bridge.extra_env {
        if !k.eq_ignore_ascii_case("DISPATCH_MCP_BIN")
            && !k.eq_ignore_ascii_case("DISPATCH_MCP_URL")
            && !k.eq_ignore_ascii_case("DISPATCH_SERVER_URL")
            && !k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN")
            && !k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN_FILE")
        {
            env_obj.insert(k.clone(), Value::String(v.clone()));
        }
    }
    env_obj.insert(
        "DISPATCH_SERVER_URL".to_string(),
        Value::String(bridge.endpoint_url.clone()),
    );
    env_obj.insert(
        "DISPATCH_WORKER_TOKEN".to_string(),
        Value::String(bridge.worker_token.expose().to_string()),
    );

    let enabled_tools = if bridge.comms_room_scoped {
        ALLOWED_COMMS_ROOM_MCP_TOOLS
    } else {
        ALLOWED_DISPATCH_CHAT_MCP_TOOLS
    };
    let auto_approve_tools = if bridge.comms_room_scoped {
        comms_room_scoped_bridge_room_id(bridge).is_some()
    } else {
        effective_autonomy != ChatAutonomyMode::PlanReadOnly
    };

    let mut dispatch_server = serde_json::Map::new();
    dispatch_server.insert(
        "command".to_string(),
        Value::String(cfg.mcp_bin.trim().to_string()),
    );
    dispatch_server.insert("args".to_string(), json!([]));
    dispatch_server.insert("env".to_string(), Value::Object(env_obj));
    dispatch_server.insert("enabled_tools".to_string(), json!(enabled_tools));
    dispatch_server.insert(
        "default_tools_approval_mode".to_string(),
        Value::String(
            if auto_approve_tools {
                "approve"
            } else {
                "prompt"
            }
            .to_string(),
        ),
    );

    json!({
        "mcp_servers": {
            "dispatch": Value::Object(dispatch_server),
        }
    })
}

/// First-class Codex `app-server` v2 WebSocket chat provider supporting streaming, session resume
/// (`thread/resume`), scoped stdio MCP bridge config, mid-turn `turn/steer`, and `turn/interrupt`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum CodexServiceTierPreference {
    #[default]
    Unset,
    Standard,
    Priority,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct ParsedCodexModelRequest<'a> {
    configured_model: Option<&'a str>,
    base_model: Option<&'a str>,
    effort: Option<&'a str>,
    service_tier: CodexServiceTierPreference,
    model_context_window: Option<u64>,
}

fn parse_context_window_param(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(n) = trimmed.parse::<u64>() {
        return (n > 0).then_some(n);
    }
    let lower = trimmed.to_ascii_lowercase();
    let (num_str, multiplier) = if let Some(prefix) = lower.strip_suffix('k') {
        (prefix, 1_000.0_f64)
    } else {
        let prefix = lower.strip_suffix('m')?;
        (prefix, 1_000_000.0_f64)
    };
    let num: f64 = num_str.parse().ok()?;
    if !num.is_finite() || num <= 0.0 {
        return None;
    }
    let scaled = (num * multiplier).round();
    if !scaled.is_finite() || scaled <= 0.0 || scaled > (u64::MAX as f64) {
        return None;
    }
    Some(scaled as u64)
}

fn parse_codex_model_request(raw: Option<&str>) -> ParsedCodexModelRequest<'_> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return ParsedCodexModelRequest::default();
    };
    let (base_id, params) = crate::hosts::parse_parameterized_model_id(trimmed);
    let mut out = ParsedCodexModelRequest {
        configured_model: Some(trimmed),
        base_model: Some(base_id),
        ..Default::default()
    };
    for (k, v) in params {
        let dim = crate::hosts::canonical_model_param_dimension(k);
        match dim.as_str() {
            "effort" => {
                out.effort = Some(v);
            }
            "fast" => {
                let norm = crate::hosts::canonical_model_param_value("fast", v);
                if norm == "true" {
                    out.service_tier = CodexServiceTierPreference::Priority;
                } else if norm == "false" {
                    out.service_tier = CodexServiceTierPreference::Standard;
                }
            }
            "context" => {
                out.model_context_window = parse_context_window_param(v);
            }
            _ => {}
        }
    }
    out
}

pub struct CodexChatProvider {
    config: Option<CodexAdapterConfig>,
    models: Vec<String>,
    active_turns: ActiveCodexControls,
}

impl fmt::Debug for CodexChatProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodexChatProvider")
            .field("config", &self.config)
            .field("models", &self.models)
            .finish()
    }
}

impl CodexChatProvider {
    pub fn unconfigured() -> Self {
        Self {
            config: None,
            models: vec!["gpt-5.3-codex".to_string(), "o3".to_string()],
            active_turns: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    pub fn new(config: CodexAdapterConfig) -> Result<Self, ChatProviderError> {
        config
            .validate()
            .map_err(|err| ChatProviderError::Unavailable {
                reason: err.to_string(),
                retryable: false,
            })?;
        Ok(Self {
            config: Some(config),
            models: vec!["gpt-5.3-codex".to_string(), "o3".to_string()],
            active_turns: Arc::new(StdMutex::new(HashMap::new())),
        })
    }

    pub const CAPABILITIES: HarnessCapabilities = HarnessCapabilities {
        supports_streaming: true,
        supports_session_resume: true,
        supports_mcp: true,
        supports_steer: true,
        supports_interrupt: true,
        supports_worktree_edits: true,
        supports_native_compact: true,
    };
}

#[async_trait]
impl HarnessProvider for CodexChatProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        RuntimeKind::Codex
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: RuntimeKind::Codex,
            provider_id: "codex-app-server".to_string(),
            display_name: "Codex".to_string(),
            configured: self.config.is_some(),
            models: self.models.clone(),
            capabilities: Self::CAPABILITIES,
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        let Some(cfg) = self.config.clone() else {
            return Err(ChatProviderError::Unconfigured);
        };

        // Borrow secret slices directly from `RuntimeSecret` rather than cloning into a
        // non-zeroizing `Vec<String>`.
        let mut secret_refs: Vec<&str> = Vec::with_capacity(2);
        if let Some(ref tok) = cfg.auth_token {
            secret_refs.push(tok.expose());
        }
        if let Some(ref bridge) = req.mcp_bridge {
            secret_refs.push(bridge.worker_token.expose());
        }

        let parsed_ws =
            super::validate_ws_endpoint_url("codex.ws_url", &cfg.ws_url).map_err(|err| {
                ChatProviderError::Unavailable {
                    reason: redact_secrets(&err.to_string(), &secret_refs),
                    retryable: false,
                }
            })?;
        let forbidden_ports: Vec<u16> = cfg
            .forbidden_loopback_ports
            .as_ref()
            .map(|map| {
                map.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .keys()
                    .copied()
                    .collect()
            })
            .unwrap_or_default();
        let validated_addrs = super::resolve_and_validate_ws_addrs(
            &parsed_ws,
            !cfg.enforce_public_ws_ip,
            &forbidden_ports,
        )
        .await
        .map_err(|reason| ChatProviderError::Unavailable {
            reason: redact_secrets(&reason, &secret_refs),
            retryable: false,
        })?;

        let mut ws_req = parsed_ws.as_str().into_client_request().map_err(|err| {
            ChatProviderError::Unavailable {
                reason: redact_secrets(&err.to_string(), &secret_refs),
                retryable: false,
            }
        })?;
        if let Some(ref token) = cfg.auth_token {
            let mut val = HeaderValue::from_str(&token.bearer_header_value()).map_err(|_| {
                ChatProviderError::Unavailable {
                    reason: "invalid codex auth header".to_string(),
                    retryable: false,
                }
            })?;
            val.set_sensitive(true);
            ws_req.headers_mut().insert(AUTHORIZATION, val);
        }

        let mut ws_cfg = WebSocketConfig::default();
        ws_cfg.max_message_size = Some(cfg.max_frame_bytes);
        ws_cfg.max_frame_size = Some(cfg.max_frame_bytes);

        let mut ws =
            super::connect_pinned_ws(ws_req, &validated_addrs, ws_cfg, cfg.connect_timeout)
                .await
                .map_err(|reason| ChatProviderError::Unavailable {
                    reason: redact_secrets(&reason, &secret_refs),
                    retryable: true,
                })?;

        // 1. JSON-RPC initialize + initialized handshake.
        let init_msg = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "clientInfo": { "name": "dispatch-server", "version": env!("CARGO_PKG_VERSION") }
            }
        });
        send_codex_json(&mut ws, &init_msg, cfg.request_timeout, &secret_refs).await?;
        let _ =
            read_codex_rpc_response(&mut ws, 1, cfg.request_timeout, &secret_refs, false).await?;
        let initialized_note = json!({ "jsonrpc": "2.0", "method": "initialized", "params": {} });
        send_codex_json(
            &mut ws,
            &initialized_note,
            cfg.request_timeout,
            &secret_refs,
        )
        .await?;

        // 2. Resume existing thread (refreshing ephemeral MCP credentials) or start a new thread
        //    whenever `working_directory`, MCP attachment, `effective_autonomy`, or
        //    `comms_room_scoped` changed so a resumed thread never inherits an earlier turn's
        //    approval mode. Under `PlanReadOnly`, strip any non-room-scoped (or malformed
        //    room-scoped) MCP bridge fail-closed to match `AcpChatProvider`.
        let (sandbox_mode, approval_policy) =
            codex_autonomy_params(req.effective_autonomy, req.working_directory.is_some());
        let effective_mcp_bridge = match req.effective_autonomy {
            ChatAutonomyMode::PlanReadOnly => req
                .mcp_bridge
                .as_ref()
                .filter(|b| comms_room_scoped_bridge_room_id(b).is_some()),
            _ => req.mcp_bridge.as_ref(),
        };
        let desired_has_mcp = effective_mcp_bridge.is_some();
        let is_comms_room_scoped_mcp = effective_mcp_bridge
            .and_then(comms_room_scoped_bridge_room_id)
            .is_some();
        let has_malformed_comms_bridge =
            effective_mcp_bridge.is_some_and(|b| b.comms_room_scoped) && !is_comms_room_scoped_mcp;

        // When an unbound turn runs under `ApprovalRequired` or `AutoEdit`, provision a fresh
        // ephemeral `0700` sandbox directory kept alive for the lifetime of this turn so Codex has
        // a real confined working directory for safe read-only inspection without elevating
        // `has_worktree` or persisting a thread handle tied to a deleted temp directory.
        let _codex_ephemeral_sandbox = if req.working_directory.is_none()
            && !has_malformed_comms_bridge
            && matches!(
                req.effective_autonomy,
                ChatAutonomyMode::ApprovalRequired | ChatAutonomyMode::AutoEdit
            ) {
            Some(AcpChatSandboxDir::create()?)
        } else {
            None
        };
        let ephemeral_codex_cwd = match _codex_ephemeral_sandbox.as_ref() {
            Some(sandbox) => {
                let canon_work =
                    std::fs::canonicalize(&sandbox.work).unwrap_or_else(|_| sandbox.work.clone());
                Some(canon_work.to_str().map(str::to_string).ok_or_else(|| {
                    ChatProviderError::Unavailable {
                        reason: "Codex ephemeral sandbox path is not valid UTF-8".to_string(),
                        retryable: false,
                    }
                })?)
            }
            None => None,
        };
        // Ephemeral comms rooms keep `ephemeral: true` and do not persist a thread handle;
        // unbound personal `/chat` keeps multi-turn resume (`ephemeral: false`, logical handle
        // `"cwd": null`) while passing each turn's fresh confined sandbox `cwd` on `thread/start`,
        // `thread/resume`, and `turn/start`.
        let ephemeral_codex_thread = is_comms_room_scoped_mcp && ephemeral_codex_cwd.is_some();
        let existing_thread_id = if ephemeral_codex_thread {
            None
        } else {
            req.existing_handle.as_ref().and_then(|v| {
                let tid = v.get("thread_id").and_then(Value::as_str)?;
                let handle_cwd = v.get("cwd").and_then(Value::as_str);
                let cwd_matches = handle_cwd == req.working_directory.as_deref();
                let mcp_matches =
                    v.get("has_mcp").and_then(Value::as_bool) == Some(desired_has_mcp);
                let autonomy_matches = v.get("autonomy").and_then(Value::as_str)
                    == Some(req.effective_autonomy.as_str());
                let comms_scoped_matches = v.get("comms_room_scoped").and_then(Value::as_bool)
                    == Some(is_comms_room_scoped_mcp);
                (cwd_matches && mcp_matches && autonomy_matches && comms_scoped_matches)
                    .then(|| tid.to_string())
            })
        };

        let parsed_codex = parse_codex_model_request(req.model.as_deref());
        let executed_model = parsed_codex.configured_model.map(str::to_string);

        let mcp_config = effective_mcp_bridge
            .map(|bridge| build_codex_mcp_config(&cfg, bridge, req.effective_autonomy));
        let thread_config = {
            let mut merged = match mcp_config {
                Some(Value::Object(map)) => map,
                _ => serde_json::Map::new(),
            };
            if let Some(ctx_tokens) = parsed_codex.model_context_window {
                merged.insert("model_context_window".to_string(), json!(ctx_tokens));
            }
            (!merged.is_empty()).then_some(Value::Object(merged))
        };

        let (thread_id, resumed_session) = if let Some(tid) = existing_thread_id {
            let mut resume_params = serde_json::Map::new();
            resume_params.insert("threadId".to_string(), json!(tid));
            resume_params.insert("sandbox".to_string(), json!(sandbox_mode));
            resume_params.insert("approvalPolicy".to_string(), json!(approval_policy));
            if let Some(cwd) = ephemeral_codex_cwd.as_deref() {
                resume_params.insert("cwd".to_string(), json!(cwd));
            }
            // Always explicitly clear `serviceTier` to `null` on resumed non-priority turns so
            // an earlier priority turn (including an interrupted/failed one whose handle was not
            // updated, or a legacy handle without `service_tier` metadata) can never leave
            // priority billing sticky on the resumed Codex thread.
            if parsed_codex.service_tier == CodexServiceTierPreference::Priority {
                resume_params.insert("serviceTier".to_string(), json!("priority"));
            } else {
                resume_params.insert("serviceTier".to_string(), Value::Null);
            }
            if let Some(ref config_val) = thread_config {
                resume_params.insert("config".to_string(), config_val.clone());
            }
            let resume_req = json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "thread/resume",
                "params": Value::Object(resume_params),
            });
            send_codex_json(&mut ws, &resume_req, cfg.request_timeout, &secret_refs).await?;
            match read_codex_rpc_response(&mut ws, 2, cfg.request_timeout, &secret_refs, true).await
            {
                Ok(result) => {
                    let resolved = result
                        .get("thread")
                        .and_then(|t| t.get("id"))
                        .and_then(Value::as_str)
                        .unwrap_or(&tid)
                        .to_string();
                    (resolved, true)
                }
                Err(ChatProviderError::HandleExpired { reason }) => {
                    return Err(ChatProviderError::HandleExpired { reason });
                }
                Err(other) => return Err(other),
            }
        } else {
            let mut start_params = serde_json::Map::new();
            start_params.insert("ephemeral".to_string(), Value::Bool(ephemeral_codex_thread));
            start_params.insert("sandbox".to_string(), json!(sandbox_mode));
            start_params.insert("approvalPolicy".to_string(), json!(approval_policy));
            if let Some(cwd) = req
                .working_directory
                .as_deref()
                .or(ephemeral_codex_cwd.as_deref())
            {
                start_params.insert("cwd".to_string(), json!(cwd));
            }
            if let Some(base_model) = parsed_codex.base_model {
                start_params.insert("model".to_string(), json!(base_model));
            }
            if parsed_codex.service_tier == CodexServiceTierPreference::Priority {
                start_params.insert("serviceTier".to_string(), json!("priority"));
            }
            if let Some(ref config_val) = thread_config {
                start_params.insert("config".to_string(), config_val.clone());
            }
            let start_req = json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "thread/start",
                "params": Value::Object(start_params),
            });
            send_codex_json(&mut ws, &start_req, cfg.request_timeout, &secret_refs).await?;
            let result =
                read_codex_rpc_response(&mut ws, 2, cfg.request_timeout, &secret_refs, false)
                    .await?;
            let tid = result
                .get("thread")
                .and_then(|t| t.get("id"))
                .and_then(Value::as_str)
                .or_else(|| result.get("threadId").and_then(Value::as_str))
                .ok_or_else(|| ChatProviderError::Unavailable {
                    reason: "codex thread/start response omitted thread id".to_string(),
                    retryable: true,
                })?
                .to_string();
            (tid, false)
        };

        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: RuntimeKind::Codex,
                model: executed_model.clone(),
                resumed_session,
            })
            .await;

        // 3. Start turn and register live steer/interrupt control channel with RAII cleanup guard.
        let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel::<CodexControlCmd>();
        let key = (req.session_id.clone(), req.turn_id.clone());
        {
            let mut map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.insert(key.clone(), ctrl_tx);
        }
        let _active_guard = MapEntryGuard {
            map: Arc::clone(&self.active_turns),
            key,
        };

        let mut turn_params = serde_json::Map::new();
        turn_params.insert("threadId".to_string(), json!(thread_id));
        turn_params.insert("approvalPolicy".to_string(), json!(approval_policy));
        if let Some(cwd) = ephemeral_codex_cwd.as_deref() {
            turn_params.insert("cwd".to_string(), json!(cwd));
        }
        if let Some(base_model) = parsed_codex.base_model {
            turn_params.insert("model".to_string(), json!(base_model));
        }
        if let Some(effort) = parsed_codex.effort {
            turn_params.insert("effort".to_string(), json!(effort));
        }
        if parsed_codex.service_tier == CodexServiceTierPreference::Priority {
            turn_params.insert("serviceTier".to_string(), json!("priority"));
        } else if resumed_session {
            turn_params.insert("serviceTier".to_string(), Value::Null);
        }
        turn_params.insert(
            "input".to_string(),
            json!([{ "type": "text", "text": build_harness_prompt(&req) }]),
        );
        let turn_start = json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "turn/start",
            "params": Value::Object(turn_params),
        });
        send_codex_json(&mut ws, &turn_start, cfg.request_timeout, &secret_refs).await?;

        let mut next_rpc_id: u64 = 10;
        let mut remote_turn_id: Option<String> = None;
        let mut pending_controls: VecDeque<CodexControlCmd> = VecDeque::new();
        let mut pending_acks: HashMap<u64, oneshot::Sender<Result<(), ChatProviderError>>> =
            HashMap::new();
        let mut accumulated = String::new();
        let mut needs_paragraph_break = false;
        let mut last_agent_message_item_id: Option<String> = None;
        let mut buffered_ws_frames: VecDeque<String> = VecDeque::new();
        let mut buffered_ws_bytes: usize = 0;
        let mut final_model = executed_model;
        let mut interrupted_reason: Option<String> = None;
        let mut deadline = tokio::time::Instant::now() + req.timeout;
        let approval_timeout = req.approval_timeout;

        let dispatch_control =
            |cmd: CodexControlCmd,
             next_id: &mut u64,
             tid: &str,
             remote_tid: &str,
             interrupted_reason: &mut Option<String>|
             -> (u64, Value, oneshot::Sender<Result<(), ChatProviderError>>) {
                *next_id += 1;
                let rpc_id = *next_id;
                match cmd {
                    CodexControlCmd::Steer { guidance, ack } => (
                        rpc_id,
                        json!({
                            "jsonrpc": "2.0",
                            "id": rpc_id,
                            "method": "turn/steer",
                            "params": {
                                "threadId": tid,
                                "expectedTurnId": remote_tid,
                                "input": [{ "type": "text", "text": guidance }],
                            }
                        }),
                        ack,
                    ),
                    CodexControlCmd::Interrupt { reason, ack } => {
                        *interrupted_reason = Some(reason.clone());
                        (
                            rpc_id,
                            json!({
                                "jsonrpc": "2.0",
                                "id": rpc_id,
                                "method": "turn/interrupt",
                                "params": {
                                    "threadId": tid,
                                    "turnId": remote_tid,
                                    "reason": reason,
                                }
                            }),
                            ack,
                        )
                    }
                }
            };

        let outcome: Result<ChatProviderTurnOutput, ChatProviderError> = loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                if let Some(ref rtid) = remote_turn_id {
                    next_rpc_id += 1;
                    let timeout_int = json!({
                        "jsonrpc": "2.0",
                        "id": next_rpc_id,
                        "method": "turn/interrupt",
                        "params": {
                            "threadId": thread_id,
                            "turnId": rtid,
                            "reason": "turn timed out",
                        }
                    });
                    let _ = send_codex_json(
                        &mut ws,
                        &timeout_int,
                        Duration::from_secs(2),
                        &secret_refs,
                    )
                    .await;
                }
                break Err(ChatProviderError::Unavailable {
                    reason: "codex chat turn timed out".to_string(),
                    retryable: true,
                });
            }

            let next_text_frame: Option<String> = if let Some(buffered) =
                buffered_ws_frames.pop_front()
            {
                buffered_ws_bytes = buffered_ws_bytes.saturating_sub(buffered.len());
                Some(buffered)
            } else {
                tokio::select! {
                    Some(cmd) = ctrl_rx.recv() => {
                        if cmd.is_stale_steer() {
                            continue;
                        }
                        if let Some(ref rtid) = remote_turn_id {
                            let (rpc_id, payload, ack) = dispatch_control(
                                cmd,
                                &mut next_rpc_id,
                                &thread_id,
                                rtid,
                                &mut interrupted_reason,
                            );
                            match send_codex_json(&mut ws, &payload, cfg.request_timeout, &secret_refs).await {
                                Ok(()) => {
                                    pending_acks.insert(rpc_id, ack);
                                }
                                Err(err) => {
                                    let _ = ack.send(Err(err));
                                }
                            }
                        } else {
                            pending_controls.push_back(cmd);
                        }
                        None
                    }
                    frame = timeout(remaining, ws.next()) => {
                        match frame {
                            Err(_) => {
                                if let Some(ref rtid) = remote_turn_id {
                                    next_rpc_id += 1;
                                    let timeout_int = json!({
                                        "jsonrpc": "2.0",
                                        "id": next_rpc_id,
                                        "method": "turn/interrupt",
                                        "params": {
                                            "threadId": thread_id,
                                            "turnId": rtid,
                                            "reason": "turn timed out",
                                        }
                                    });
                                    let _ = send_codex_json(
                                        &mut ws,
                                        &timeout_int,
                                        Duration::from_secs(2),
                                        &secret_refs,
                                    )
                                    .await;
                                }
                                break Err(ChatProviderError::Unavailable {
                                    reason: "codex chat turn timed out".to_string(),
                                    retryable: true,
                                });
                            }
                            Ok(None) | Ok(Some(Ok(Message::Close(_)))) => {
                                if let Some(reason) = interrupted_reason {
                                    let safe_partial = sanitize_provider_text(&accumulated, &secret_refs);
                                    break Err(ChatProviderError::Interrupted {
                                        partial_text: (!safe_partial.trim().is_empty())
                                            .then_some(safe_partial),
                                        reason: sanitize_provider_text(&reason, &secret_refs),
                                    });
                                }
                                break Err(ChatProviderError::Unavailable {
                                    reason: "codex websocket closed before turn completed".to_string(),
                                    retryable: true,
                                });
                            }
                            Ok(Some(Err(err))) => {
                                break Err(ChatProviderError::Unavailable {
                                    reason: sanitize_provider_text(&err.to_string(), &secret_refs),
                                    retryable: true,
                                });
                            }
                            Ok(Some(Ok(Message::Ping(payload)))) => {
                                let _ = timeout(Duration::from_secs(2), ws.send(Message::Pong(payload))).await;
                                None
                            }
                            Ok(Some(Ok(Message::Text(text)))) => Some(text.to_string()),
                            Ok(Some(Ok(_))) => None,
                        }
                    }
                }
            };

            let Some(text) = next_text_frame else {
                continue;
            };

            let Ok(val) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            // Client-bound JSON-RPC responses carry `id` and NO `method`.
            // Server-to-client requests carry both `method` and `id` and must
            // fall through to the request handler even if `id` collides (e.g. 3).
            if val.get("method").is_none()
                && let Some(resp_id) = val.get("id").and_then(Value::as_u64)
            {
                if resp_id == 3 {
                    if let Some(err) = val.get("error") {
                        let msg = err
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("codex turn/start failed");
                        break Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(msg, &secret_refs),
                            retryable: true,
                        });
                    }
                    if let Some(tid) = val
                        .get("result")
                        .and_then(|r| r.get("turn"))
                        .and_then(|t| t.get("id"))
                        .and_then(Value::as_str)
                    {
                        remote_turn_id = Some(tid.to_string());
                        while let Some(queued_cmd) = pending_controls.pop_front() {
                            if queued_cmd.is_stale_steer() {
                                continue;
                            }
                            let (rpc_id, payload, ack) = dispatch_control(
                                queued_cmd,
                                &mut next_rpc_id,
                                &thread_id,
                                tid,
                                &mut interrupted_reason,
                            );
                            match send_codex_json(
                                &mut ws,
                                &payload,
                                cfg.request_timeout,
                                &secret_refs,
                            )
                            .await
                            {
                                Ok(()) => {
                                    pending_acks.insert(rpc_id, ack);
                                }
                                Err(err) => {
                                    let _ = ack.send(Err(err));
                                }
                            }
                        }
                    }
                    continue;
                }
                if let Some(ack) = pending_acks.remove(&resp_id) {
                    if let Some(err) = val.get("error") {
                        let msg = err
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("codex control RPC failed");
                        let _ = ack.send(Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(msg, &secret_refs),
                            retryable: false,
                        }));
                    } else {
                        let _ = ack.send(Ok(()));
                    }
                    continue;
                }
            }
            if let Some(method) = val.get("method").and_then(Value::as_str) {
                let params = val.get("params").cloned().unwrap_or_else(|| json!({}));
                // Server-to-client JSON-RPC requests carry both `method` and `id`.
                if let Some(rpc_req_id) = val.get("id").filter(|v| !v.is_null()) {
                    let lower_method = method.to_ascii_lowercase();
                    if lower_method == "mcpserver/elicitation/request" {
                        let accepted = should_accept_codex_mcp_elicitation(
                            &params,
                            req.effective_autonomy,
                            effective_mcp_bridge,
                            &thread_id,
                            remote_turn_id.as_deref(),
                        );
                        let (result_payload, resolution, reason) = if accepted {
                            (
                                json!({ "action": "accept", "content": {} }),
                                "auto_approved_dispatch_mcp",
                                "permitted Dispatch MCP tool-call elicitation",
                            )
                        } else {
                            (
                                json!({ "action": "decline" }),
                                "declined_mcp_elicitation",
                                "declined non-allowlisted or unsupported MCP elicitation request",
                            )
                        };
                        let _ = event_tx
                            .send(ChatTurnEvent::ApprovalResolved {
                                decision_card_id: None,
                                approved: accepted,
                                resolution: resolution.to_string(),
                                reason: Some(reason.to_string()),
                            })
                            .await;
                        let reply = json!({
                            "jsonrpc": "2.0",
                            "id": rpc_req_id,
                            "result": result_payload
                        });
                        if let Err(err) =
                            send_codex_json(&mut ws, &reply, cfg.request_timeout, &secret_refs)
                                .await
                        {
                            break Err(err);
                        }
                    } else if lower_method.contains("approval") {
                        let (action, summary) =
                            classify_codex_approval_request(method, &params, &secret_refs);

                        let mut interrupt_cmd_during_approval: Option<CodexControlCmd> = None;
                        let mut ws_closed_during_approval: Option<ChatProviderError> = None;
                        let mut timed_out_during_approval = false;
                        let mut waited_on_approval_bridge = false;
                        let mut suspended_turn_budget: Option<Duration> = None;
                        let has_grant_root = params.get("grantRoot").is_some_and(|v| match v {
                            Value::Null => false,
                            Value::String(s) => !s.trim().is_empty(),
                            _ => true,
                        });
                        let decision = match req.effective_autonomy {
                            ChatAutonomyMode::PlanReadOnly => {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: false,
                                        resolution: "declined_read_only".to_string(),
                                        reason: Some(
                                            "approval request blocked under plan_read_only autonomy"
                                                .to_string(),
                                        ),
                                    })
                                    .await;
                                "decline"
                            }
                            ChatAutonomyMode::ApprovalRequired
                                if !has_grant_root
                                    && !has_malformed_comms_bridge
                                    && !is_privileged_or_deploy_action(action)
                                    && remote_turn_id.is_some()
                                    && matches!(
                                        lower_method.as_str(),
                                        "item/commandexecution/requestapproval"
                                            | "item/command_execution/requestapproval"
                                    )
                                    && is_safe_read_only_codex_command_approval_for_turn(
                                        &params,
                                        req.working_directory
                                            .as_deref()
                                            .or(ephemeral_codex_cwd.as_deref()),
                                        Some(thread_id.as_str()),
                                        remote_turn_id.as_deref(),
                                        cfg.isolated_home,
                                        cfg.isolated_home,
                                    ) =>
                            {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: true,
                                        resolution: "auto_approved_read_only_inspection"
                                            .to_string(),
                                        reason: Some(
                                            "safe read-only inspection command permitted under approval_required autonomy"
                                                .to_string(),
                                        ),
                                    })
                                    .await;
                                "accept"
                            }
                            ChatAutonomyMode::FullAccess
                                if !is_privileged_or_deploy_action(action) =>
                            {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: true,
                                        resolution: "auto_approved_full_access".to_string(),
                                        reason: Some(
                                            "permitted under full_access autonomy".to_string(),
                                        ),
                                    })
                                    .await;
                                "accept"
                            }
                            ChatAutonomyMode::AutoApprove
                                if !has_grant_root
                                    && !is_privileged_or_deploy_action(action)
                                    && req.working_directory.is_some()
                                    && matches!(
                                        lower_method.as_str(),
                                        "item/filechange/requestapproval"
                                            | "item/file_change/requestapproval"
                                            | "applypatchapproval"
                                    )
                                    && codex_file_change_paths_confined(
                                        &params,
                                        req.working_directory.as_deref(),
                                    ) =>
                            {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: true,
                                        resolution: "auto_approved".to_string(),
                                        reason: Some(
                                            "permitted under auto_approve workspace autonomy"
                                                .to_string(),
                                        ),
                                    })
                                    .await;
                                "accept"
                            }
                            ChatAutonomyMode::AutoEdit
                                if !has_grant_root
                                    && !has_malformed_comms_bridge
                                    && should_auto_approve_in_auto_edit(
                                        method,
                                        action,
                                        req.working_directory.is_some(),
                                    )
                                    && codex_file_change_paths_confined(
                                        &params,
                                        req.working_directory.as_deref(),
                                    ) =>
                            {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: true,
                                        resolution: "auto_approved".to_string(),
                                        reason: Some(
                                            "permitted under auto_edit workspace autonomy"
                                                .to_string(),
                                        ),
                                    })
                                    .await;
                                "accept"
                            }
                            ChatAutonomyMode::AutoEdit
                                if !has_grant_root
                                    && !has_malformed_comms_bridge
                                    && !is_privileged_or_deploy_action(action)
                                    && req.working_directory.is_some()
                                    && remote_turn_id.is_some()
                                    && matches!(
                                        lower_method.as_str(),
                                        "item/commandexecution/requestapproval"
                                            | "item/command_execution/requestapproval"
                                    )
                                    && is_workspace_confined_codex_command_approval_for_turn(
                                        &params,
                                        req.working_directory.as_deref(),
                                        Some(thread_id.as_str()),
                                        remote_turn_id.as_deref(),
                                    ) =>
                            {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: true,
                                        resolution: "auto_approved_workspace_command".to_string(),
                                        reason: Some(
                                            "workspace-confined command permitted under auto_edit autonomy"
                                                .to_string(),
                                        ),
                                    })
                                    .await;
                                "accept"
                            }
                            ChatAutonomyMode::AutoEdit
                                if !has_grant_root
                                    && !has_malformed_comms_bridge
                                    && !is_privileged_or_deploy_action(action)
                                    && req.working_directory.is_none()
                                    && remote_turn_id.is_some()
                                    && matches!(
                                        lower_method.as_str(),
                                        "item/commandexecution/requestapproval"
                                            | "item/command_execution/requestapproval"
                                    )
                                    && is_safe_read_only_codex_command_approval_for_turn(
                                        &params,
                                        ephemeral_codex_cwd.as_deref(),
                                        Some(thread_id.as_str()),
                                        remote_turn_id.as_deref(),
                                        cfg.isolated_home,
                                        cfg.isolated_home,
                                    ) =>
                            {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: None,
                                        approved: true,
                                        resolution: "auto_approved_read_only_inspection"
                                            .to_string(),
                                        reason: Some(
                                            "safe read-only inspection command permitted under unbound auto_edit autonomy"
                                                .to_string(),
                                        ),
                                    })
                                    .await;
                                "accept"
                            }
                            _ => {
                                while let Ok(cmd) = ctrl_rx.try_recv() {
                                    if !cmd.is_stale_steer() {
                                        pending_controls.push_back(cmd);
                                    }
                                }
                                let has_pending_interrupt = interrupted_reason.is_some()
                                    || pending_controls
                                        .iter()
                                        .any(|c| matches!(c, CodexControlCmd::Interrupt { .. }));
                                if has_pending_interrupt {
                                    "decline"
                                } else if deadline
                                    .saturating_duration_since(tokio::time::Instant::now())
                                    .is_zero()
                                {
                                    timed_out_during_approval = true;
                                    "decline"
                                } else if let Some(ref bridge) = req.approval_bridge {
                                    match bridge
                                        .request_approval(ChatApprovalRequest {
                                            action,
                                            summary: summary.clone(),
                                            repository: req.repository.clone(),
                                        })
                                        .await
                                    {
                                        None => "decline",
                                        Some(mut pending) => {
                                            let card_id = pending.decision_card_id().clone();
                                            let remaining_turn_budget = deadline
                                                .saturating_duration_since(
                                                    tokio::time::Instant::now(),
                                                );
                                            if remaining_turn_budget.is_zero() {
                                                let _ = bridge
                                                    .cancel_approval(
                                                        &card_id,
                                                        "timed_out",
                                                        "approval request timed out",
                                                    )
                                                    .await;
                                                let removed_waiter = pending.take_waiter();
                                                drop(pending);
                                                if removed_waiter {
                                                    let _ = event_tx
                                                        .send(ChatTurnEvent::ApprovalResolved {
                                                            decision_card_id: Some(card_id),
                                                            approved: false,
                                                            resolution: "timed_out".to_string(),
                                                            reason: Some(
                                                                "approval request timed out"
                                                                    .to_string(),
                                                            ),
                                                        })
                                                        .await;
                                                }
                                                timed_out_during_approval = true;
                                                "decline"
                                            } else {
                                                waited_on_approval_bridge = true;
                                                suspended_turn_budget = Some(remaining_turn_budget);
                                                let appr_deadline = approval_timeout
                                                    .map(|d| tokio::time::Instant::now() + d);
                                                enum CodexApprovalWaitOutcome {
                                                    Decided(&'static str),
                                                    TimedOut,
                                                    Interrupted(CodexControlCmd),
                                                    WsClosed(ChatProviderError),
                                                }
                                                let wait_outcome = loop {
                                                    match ctrl_rx.try_recv() {
                                                        Ok(
                                                            cmd @ CodexControlCmd::Interrupt {
                                                                ..
                                                            },
                                                        ) => {
                                                            break CodexApprovalWaitOutcome::Interrupted(cmd);
                                                        }
                                                        Ok(CodexControlCmd::Steer {
                                                            ack, ..
                                                        }) => {
                                                            let _ = ack.send(Err(ChatProviderError::Unavailable {
                                                            reason: "cannot steer while awaiting approval".to_string(),
                                                            retryable: true,
                                                        }));
                                                            continue;
                                                        }
                                                        Err(_) => {}
                                                    }
                                                    if appr_deadline.is_some_and(|dl| {
                                                        tokio::time::Instant::now() >= dl
                                                    }) {
                                                        break CodexApprovalWaitOutcome::TimedOut;
                                                    }
                                                    let approval_sleep = async {
                                                        match appr_deadline {
                                                            Some(dl) => {
                                                                tokio::time::sleep_until(dl).await
                                                            }
                                                            None => {
                                                                std::future::pending::<()>().await
                                                            }
                                                        }
                                                    };
                                                    tokio::select! {
                                                        res = pending.receiver_mut() => {
                                                            match res {
                                                                Ok(ChatApprovalDecision::Approved { .. }) => {
                                                                    break CodexApprovalWaitOutcome::Decided("accept");
                                                                }
                                                                Ok(ChatApprovalDecision::Rejected { .. })
                                                                | Err(_) => {
                                                                    break CodexApprovalWaitOutcome::Decided("decline");
                                                                }
                                                            }
                                                        }
                                                        _ = approval_sleep => {
                                                            break CodexApprovalWaitOutcome::TimedOut;
                                                        }
                                                        Some(cmd) = ctrl_rx.recv() => {
                                                            match cmd {
                                                                cmd @ CodexControlCmd::Interrupt { .. } => {
                                                                    break CodexApprovalWaitOutcome::Interrupted(cmd);
                                                                }
                                                                CodexControlCmd::Steer { ack, .. } => {
                                                                    let _ = ack.send(Err(ChatProviderError::Unavailable {
                                                                        reason: "cannot steer while awaiting approval".to_string(),
                                                                        retryable: true,
                                                                    }));
                                                                }
                                                            }
                                                        }
                                                        ws_ev = ws.next() => {
                                                            match ws_ev {
                                                                Some(Ok(Message::Ping(payload))) => {
                                                                    let _ = timeout(
                                                                        Duration::from_secs(2),
                                                                        ws.send(Message::Pong(payload)),
                                                                    )
                                                                    .await;
                                                                }
                                                                Some(Ok(Message::Text(txt))) => {
                                                                    if buffered_ws_frames.len() >= MAX_PAUSED_BUFFERED_FRAMES
                                                                        || buffered_ws_bytes.saturating_add(txt.len())
                                                                            > MAX_PAUSED_BUFFERED_BYTES
                                                                    {
                                                                        break CodexApprovalWaitOutcome::WsClosed(
                                                                            ChatProviderError::Unavailable {
                                                                                reason: "codex websocket buffered frame/byte limit exceeded while awaiting approval".to_string(),
                                                                                retryable: true,
                                                                            },
                                                                        );
                                                                    }
                                                                    buffered_ws_bytes =
                                                                        buffered_ws_bytes.saturating_add(txt.len());
                                                                    buffered_ws_frames.push_back(txt.to_string());
                                                                }
                                                                None | Some(Ok(Message::Close(_))) => {
                                                                    break CodexApprovalWaitOutcome::WsClosed(
                                                                        ChatProviderError::Unavailable {
                                                                            reason: "codex websocket closed while awaiting approval".to_string(),
                                                                            retryable: true,
                                                                        },
                                                                    );
                                                                }
                                                                Some(Err(err)) => {
                                                                    break CodexApprovalWaitOutcome::WsClosed(
                                                                        ChatProviderError::Unavailable {
                                                                            reason: sanitize_provider_text(&err.to_string(), &secret_refs),
                                                                            retryable: true,
                                                                        },
                                                                    );
                                                                }
                                                                Some(Ok(_)) => {}
                                                            }
                                                        }
                                                    }
                                                };
                                                match wait_outcome {
                                                    CodexApprovalWaitOutcome::Decided(d) => {
                                                        let _ = pending.take_waiter();
                                                        drop(pending);
                                                        d
                                                    }
                                                    CodexApprovalWaitOutcome::TimedOut => {
                                                        // Use DB CAS (`cancel_approval`) as the single
                                                        // source of truth: drain on `AlreadyResolved`,
                                                        // or on `Failed` when `!pending.take_waiter()`
                                                        // proves the owner resolution already claimed
                                                        // the waiter in-flight.
                                                        let cancel_outcome = bridge
                                                            .cancel_approval(
                                                                &card_id,
                                                                "timed_out",
                                                                "approval request timed out",
                                                            )
                                                            .await;
                                                        let (removed_early, should_drain) =
                                                        match cancel_outcome {
                                                            CancelApprovalOutcome::AlreadyResolved => {
                                                                (None, true)
                                                            }
                                                            CancelApprovalOutcome::Failed => {
                                                                let removed = pending.take_waiter();
                                                                (Some(removed), !removed)
                                                            }
                                                            CancelApprovalOutcome::Cancelled => {
                                                                (Some(pending.take_waiter()), false)
                                                            }
                                                        };
                                                        let owner_decision = if should_drain {
                                                            let drain_deadline =
                                                                if suspended_turn_budget.is_some() {
                                                                    tokio::time::Instant::now()
                                                                        + Duration::from_secs(10)
                                                                } else {
                                                                    (tokio::time::Instant::now()
                                                                        + Duration::from_secs(10))
                                                                    .min(deadline)
                                                                };
                                                            loop {
                                                                let wait = drain_deadline
                                                                    .saturating_duration_since(
                                                                        tokio::time::Instant::now(),
                                                                    );
                                                                if wait.is_zero() {
                                                                    break None;
                                                                }
                                                                tokio::select! {
                                                                    res = timeout(wait, pending.receiver_mut()) => {
                                                                        break res.ok().and_then(Result::ok);
                                                                    }
                                                                    Some(cmd) = ctrl_rx.recv() => {
                                                                        match cmd {
                                                                            cmd @ CodexControlCmd::Interrupt { .. } => {
                                                                                interrupt_cmd_during_approval = Some(cmd);
                                                                                break None;
                                                                            }
                                                                            CodexControlCmd::Steer { ack, .. } => {
                                                                                let _ = ack.send(Err(ChatProviderError::Unavailable {
                                                                                    reason: "cannot steer while awaiting approval".to_string(),
                                                                                    retryable: true,
                                                                                }));
                                                                            }
                                                                        }
                                                                    }
                                                                }
                                                            }
                                                        } else {
                                                            None
                                                        };
                                                        let removed_waiter = removed_early
                                                            .unwrap_or_else(|| {
                                                                pending.take_waiter()
                                                            });
                                                        drop(pending);
                                                        let within_turn_deadline =
                                                            suspended_turn_budget.is_some()
                                                                || tokio::time::Instant::now()
                                                                    < deadline;
                                                        if interrupt_cmd_during_approval.is_some() {
                                                            if removed_waiter {
                                                                let _ = event_tx
                                                                .send(ChatTurnEvent::ApprovalResolved {
                                                                    decision_card_id: Some(card_id),
                                                                    approved: false,
                                                                    resolution: "cancelled"
                                                                        .to_string(),
                                                                    reason: Some(
                                                                        "approval cancelled because turn was interrupted"
                                                                            .to_string(),
                                                                    ),
                                                                })
                                                                .await;
                                                            }
                                                            "decline"
                                                        } else if let Some(decision) =
                                                            owner_decision
                                                            && within_turn_deadline
                                                        {
                                                            if decision.is_approved() {
                                                                "accept"
                                                            } else {
                                                                "decline"
                                                            }
                                                        } else {
                                                            if removed_waiter {
                                                                let _ = event_tx
                                                                .send(
                                                                    ChatTurnEvent::ApprovalResolved {
                                                                        decision_card_id: Some(
                                                                            card_id,
                                                                        ),
                                                                        approved: false,
                                                                        resolution: "timed_out"
                                                                            .to_string(),
                                                                        reason: Some(
                                                                            "approval request timed out"
                                                                                .to_string(),
                                                                        ),
                                                                    },
                                                                )
                                                                .await;
                                                            }
                                                            "decline"
                                                        }
                                                    }
                                                    CodexApprovalWaitOutcome::Interrupted(cmd) => {
                                                        let _ = bridge
                                                        .cancel_approval(
                                                            &card_id,
                                                            "cancelled",
                                                            "approval cancelled because turn was interrupted",
                                                        )
                                                        .await;
                                                        let removed_waiter = pending.take_waiter();
                                                        drop(pending);
                                                        if removed_waiter {
                                                            let _ = event_tx
                                                            .send(ChatTurnEvent::ApprovalResolved {
                                                                decision_card_id: Some(card_id),
                                                                approved: false,
                                                                resolution: "cancelled".to_string(),
                                                                reason: Some(
                                                                    "approval cancelled because turn was interrupted"
                                                                        .to_string(),
                                                                ),
                                                            })
                                                            .await;
                                                        }
                                                        interrupt_cmd_during_approval = Some(cmd);
                                                        "decline"
                                                    }
                                                    CodexApprovalWaitOutcome::WsClosed(err) => {
                                                        let _ = bridge
                                                        .cancel_approval(
                                                            &card_id,
                                                            "cancelled",
                                                            "approval cancelled because codex websocket closed",
                                                        )
                                                        .await;
                                                        let removed_waiter = pending.take_waiter();
                                                        drop(pending);
                                                        if removed_waiter {
                                                            let _ = event_tx
                                                            .send(ChatTurnEvent::ApprovalResolved {
                                                                decision_card_id: Some(card_id),
                                                                approved: false,
                                                                resolution: "cancelled".to_string(),
                                                                reason: Some(
                                                                    "approval cancelled because codex websocket closed"
                                                                        .to_string(),
                                                                ),
                                                            })
                                                            .await;
                                                        }
                                                        ws_closed_during_approval = Some(err);
                                                        "decline"
                                                    }
                                                }
                                            }
                                        }
                                    }
                                } else {
                                    let _ = event_tx
                                        .send(ChatTurnEvent::ApprovalRequested {
                                            action,
                                            summary,
                                            repository: req.repository.clone(),
                                            decision_card_id: None,
                                        })
                                        .await;
                                    "decline"
                                }
                            }
                        };

                        if let Some(ws_err) = ws_closed_during_approval {
                            break Err(ws_err);
                        }

                        let mut lease_lost_on_resume = false;
                        if waited_on_approval_bridge
                            && interrupt_cmd_during_approval.is_none()
                            && !timed_out_during_approval
                            && let Some(ref bridge) = req.approval_bridge
                            && !bridge.on_approval_wait_finished().await
                        {
                            lease_lost_on_resume = true;
                        }
                        let effective_decision = if lease_lost_on_resume {
                            "decline"
                        } else {
                            decision
                        };

                        let reply = json!({
                            "jsonrpc": "2.0",
                            "id": rpc_req_id,
                            "result": { "decision": effective_decision }
                        });
                        if let Err(err) =
                            send_codex_json(&mut ws, &reply, cfg.request_timeout, &secret_refs)
                                .await
                        {
                            if let Some(int_cmd) = interrupt_cmd_during_approval {
                                match int_cmd {
                                    CodexControlCmd::Interrupt { ack, .. }
                                    | CodexControlCmd::Steer { ack, .. } => {
                                        let _ = ack.send(Err(ChatProviderError::TurnNotRunning));
                                    }
                                }
                            }
                            break Err(err);
                        }
                        if timed_out_during_approval {
                            if let Some(ref rtid) = remote_turn_id {
                                next_rpc_id += 1;
                                let timeout_int = json!({
                                    "jsonrpc": "2.0",
                                    "id": next_rpc_id,
                                    "method": "turn/interrupt",
                                    "params": {
                                        "threadId": thread_id,
                                        "turnId": rtid,
                                        "reason": "turn timed out",
                                    }
                                });
                                let _ = send_codex_json(
                                    &mut ws,
                                    &timeout_int,
                                    Duration::from_secs(2),
                                    &secret_refs,
                                )
                                .await;
                            }
                            break Err(ChatProviderError::Unavailable {
                                reason: "codex chat turn timed out".to_string(),
                                retryable: true,
                            });
                        }
                        if lease_lost_on_resume {
                            if let Some(ref rtid) = remote_turn_id {
                                let interrupt_payload = json!({
                                    "jsonrpc": "2.0",
                                    "id": next_rpc_id,
                                    "method": "turn/interrupt",
                                    "params": {
                                        "threadId": thread_id,
                                        "turnId": rtid,
                                    }
                                });
                                let _ = send_codex_json(
                                    &mut ws,
                                    &interrupt_payload,
                                    cfg.request_timeout,
                                    &secret_refs,
                                )
                                .await;
                            }
                            break Err(ChatProviderError::Interrupted {
                                partial_text: (!accumulated.trim().is_empty())
                                    .then(|| sanitize_provider_text(&accumulated, &secret_refs)),
                                reason: "Turn lease lost when resuming after approval".to_string(),
                            });
                        }
                        if let Some(remaining_budget) = suspended_turn_budget {
                            deadline = tokio::time::Instant::now() + remaining_budget;
                        }

                        let interrupted_during_approval = interrupt_cmd_during_approval.is_some();
                        if let Some(int_cmd) = interrupt_cmd_during_approval {
                            if let Some(ref rtid) = remote_turn_id {
                                let (rpc_id, payload, ack) = dispatch_control(
                                    int_cmd,
                                    &mut next_rpc_id,
                                    &thread_id,
                                    rtid,
                                    &mut interrupted_reason,
                                );
                                match send_codex_json(
                                    &mut ws,
                                    &payload,
                                    cfg.request_timeout,
                                    &secret_refs,
                                )
                                .await
                                {
                                    Ok(()) => {
                                        pending_acks.insert(rpc_id, ack);
                                    }
                                    Err(err) => {
                                        let _ = ack.send(Err(err));
                                    }
                                }
                            } else {
                                pending_controls.push_back(int_cmd);
                            }
                        }
                        let has_queued_interrupt = pending_controls
                            .iter()
                            .any(|c| matches!(c, CodexControlCmd::Interrupt { .. }));
                        if interrupted_during_approval
                            || interrupted_reason.is_some()
                            || has_queued_interrupt
                        {
                            // Reject any queued Steer commands instead of flushing them after an
                            // interrupt arrived before or during the approval pause.
                            let mut kept = VecDeque::new();
                            while let Some(queued_cmd) = pending_controls.pop_front() {
                                match queued_cmd {
                                    CodexControlCmd::Steer { ack, .. } => {
                                        let _ = ack.send(Err(ChatProviderError::Unavailable {
                                            reason: "cannot steer an interrupted turn".to_string(),
                                            retryable: false,
                                        }));
                                    }
                                    other => kept.push_back(other),
                                }
                            }
                            pending_controls = kept;
                        }
                        if let Some(ref rtid) = remote_turn_id {
                            while let Some(queued_cmd) = pending_controls.pop_front() {
                                if queued_cmd.is_stale_steer() {
                                    continue;
                                }
                                let (rpc_id, payload, ack) = dispatch_control(
                                    queued_cmd,
                                    &mut next_rpc_id,
                                    &thread_id,
                                    rtid,
                                    &mut interrupted_reason,
                                );
                                match send_codex_json(
                                    &mut ws,
                                    &payload,
                                    cfg.request_timeout,
                                    &secret_refs,
                                )
                                .await
                                {
                                    Ok(()) => {
                                        pending_acks.insert(rpc_id, ack);
                                    }
                                    Err(err) => {
                                        let _ = ack.send(Err(err));
                                    }
                                }
                            }
                        }
                    } else {
                        let unsupported = json!({
                            "jsonrpc": "2.0",
                            "id": rpc_req_id,
                            "error": {
                                "code": -32601,
                                "message": "server-to-client method not supported by dispatch chat runtime"
                            }
                        });
                        let _ = send_codex_json(
                            &mut ws,
                            &unsupported,
                            cfg.request_timeout,
                            &secret_refs,
                        )
                        .await;
                    }
                    continue;
                }
                if matches!(
                    method,
                    "item/started"
                        | "item/completed"
                        | "item/reasoning/summaryTextDelta"
                        | "item/reasoning/textDelta"
                        | "item/reasoning/summaryPartAdded"
                        | "item/plan/delta"
                ) {
                    if !accumulated.is_empty() {
                        needs_paragraph_break = true;
                    }
                    if method == "item/started"
                        && let Some(item) = params.get("item")
                        && item.get("type").and_then(Value::as_str) == Some("agentMessage")
                        && let Some(id) = item
                            .get("id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                    {
                        last_agent_message_item_id = Some(id.to_string());
                    }
                }
                if matches!(method, "item/agentMessage/delta" | "turn/delta")
                    && let Some(id) = params
                        .get("itemId")
                        .or_else(|| params.get("item_id"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                {
                    if last_agent_message_item_id
                        .as_deref()
                        .is_some_and(|prev| prev != id)
                        && !accumulated.is_empty()
                    {
                        needs_paragraph_break = true;
                    }
                    last_agent_message_item_id = Some(id.to_string());
                }
                match normalize_codex_notification_with_secrets(method, &params, &secret_refs) {
                    Some(ChatTurnEvent::DeltaText { delta }) => {
                        let mut safe_delta = sanitize_provider_text(&delta, &secret_refs);
                        if !safe_delta.is_empty() {
                            if needs_paragraph_break {
                                let sep = paragraph_break_separator(&accumulated, &safe_delta);
                                if !sep.is_empty() {
                                    safe_delta = format!("{sep}{safe_delta}");
                                }
                                needs_paragraph_break = false;
                            }
                            push_bounded_accumulated(
                                &mut accumulated,
                                &safe_delta,
                                DEFAULT_MAX_RESPONSE_BYTES,
                            );
                            let _ = event_tx
                                .send(ChatTurnEvent::DeltaText { delta: safe_delta })
                                .await;
                        }
                    }
                    Some(ChatTurnEvent::TurnCompleted { final_text, model }) => {
                        if final_model.is_none() {
                            final_model = model;
                        }
                        let resolved_text = if final_text.trim().is_empty() {
                            sanitize_provider_text(&accumulated, &secret_refs)
                        } else {
                            sanitize_provider_text(&final_text, &secret_refs)
                        };
                        let new_handle = if ephemeral_codex_thread {
                            None
                        } else {
                            Some(json!({
                                "provider": "codex",
                                "thread_id": thread_id,
                                "cwd": req.working_directory,
                                "has_mcp": desired_has_mcp,
                                "autonomy": req.effective_autonomy.as_str(),
                                "comms_room_scoped": is_comms_room_scoped_mcp,
                                "service_tier": (parsed_codex.service_tier
                                    == CodexServiceTierPreference::Priority)
                                    .then_some("priority"),
                            }))
                        };
                        break Ok(ChatProviderTurnOutput {
                            new_handle,
                            final_text: (!resolved_text.trim().is_empty()).then_some(resolved_text),
                            model: final_model,
                            interrupted: false,
                        });
                    }
                    Some(ChatTurnEvent::TurnInterrupted {
                        partial_text,
                        reason,
                    }) => {
                        let resolved = partial_text
                            .map(|t| sanitize_provider_text(&t, &secret_refs))
                            .filter(|t| !t.trim().is_empty())
                            .or_else(|| {
                                let safe = sanitize_provider_text(&accumulated, &secret_refs);
                                (!safe.trim().is_empty()).then_some(safe)
                            });
                        break Err(ChatProviderError::Interrupted {
                            partial_text: resolved,
                            reason: sanitize_provider_text(&reason, &secret_refs),
                        });
                    }
                    Some(ChatTurnEvent::TurnFailed { error, retryable }) => {
                        break Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&error, &secret_refs),
                            retryable,
                        });
                    }
                    Some(other_ev) => {
                        let _ = event_tx
                            .send(sanitize_provider_event(other_ev, &secret_refs))
                            .await;
                    }
                    None => {}
                }
            }
        };

        for (_, ack) in pending_acks.drain() {
            let _ = ack.send(Err(ChatProviderError::TurnNotRunning));
        }
        while let Some(cmd) = pending_controls.pop_front() {
            match cmd {
                CodexControlCmd::Steer { ack, .. } | CodexControlCmd::Interrupt { ack, .. } => {
                    let _ = ack.send(Err(ChatProviderError::TurnNotRunning));
                }
            }
        }
        outcome
    }

    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        let wait = self
            .config
            .as_ref()
            .map(|c| c.request_timeout)
            .unwrap_or_else(|| Duration::from_secs(10));
        let tx = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.get(&(session_id.clone(), turn_id.clone())).cloned()
        };
        let Some(tx) = tx else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        let (ack_tx, ack_rx) = oneshot::channel();
        tx.send(CodexControlCmd::Steer {
            guidance: guidance.to_string(),
            ack: ack_tx,
        })
        .map_err(|_| ChatProviderError::TurnNotRunning)?;
        timeout(wait, ack_rx)
            .await
            .map_err(|_| ChatProviderError::Unavailable {
                reason: "codex turn/steer ack timed out".to_string(),
                retryable: true,
            })?
            .map_err(|_| ChatProviderError::TurnNotRunning)?
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        let wait = self
            .config
            .as_ref()
            .map(|c| c.request_timeout)
            .unwrap_or_else(|| Duration::from_secs(10));
        let tx = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.get(&(session_id.clone(), turn_id.clone())).cloned()
        };
        let Some(tx) = tx else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        let (ack_tx, ack_rx) = oneshot::channel();
        tx.send(CodexControlCmd::Interrupt {
            reason: reason.to_string(),
            ack: ack_tx,
        })
        .map_err(|_| ChatProviderError::TurnNotRunning)?;
        timeout(wait, ack_rx)
            .await
            .map_err(|_| ChatProviderError::Unavailable {
                reason: "codex turn/interrupt ack timed out".to_string(),
                retryable: true,
            })?
            .map_err(|_| ChatProviderError::TurnNotRunning)?
    }

    async fn compact_session(
        &self,
        req: ChatSessionCompactRequest,
    ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
        let Some(cfg) = self.config.clone() else {
            return Err(ChatProviderError::Unconfigured);
        };

        let tid = req
            .existing_handle
            .get("thread_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ChatProviderError::HandleExpired {
                reason: "persisted codex runtime handle is missing thread_id".to_string(),
            })?
            .to_string();

        let mut secret_refs: Vec<&str> = Vec::with_capacity(1);
        if let Some(ref tok) = cfg.auth_token {
            secret_refs.push(tok.expose());
        }

        let deadline = tokio::time::Instant::now() + req.timeout;
        let remaining_step = |cap: Duration| -> Result<Duration, ChatProviderError> {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                Err(ChatProviderError::Unavailable {
                    reason: "codex compaction timed out".to_string(),
                    retryable: true,
                })
            } else {
                Ok(rem.min(cap))
            }
        };

        let parsed_ws =
            super::validate_ws_endpoint_url("codex.ws_url", &cfg.ws_url).map_err(|err| {
                ChatProviderError::Unavailable {
                    reason: redact_secrets(&err.to_string(), &secret_refs),
                    retryable: false,
                }
            })?;
        let forbidden_ports: Vec<u16> = cfg
            .forbidden_loopback_ports
            .as_ref()
            .map(|map| {
                map.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .keys()
                    .copied()
                    .collect()
            })
            .unwrap_or_default();
        let validated_addrs = super::resolve_and_validate_ws_addrs(
            &parsed_ws,
            !cfg.enforce_public_ws_ip,
            &forbidden_ports,
        )
        .await
        .map_err(|reason| ChatProviderError::Unavailable {
            reason: redact_secrets(&reason, &secret_refs),
            retryable: false,
        })?;

        let mut ws_req = parsed_ws.as_str().into_client_request().map_err(|err| {
            ChatProviderError::Unavailable {
                reason: redact_secrets(&err.to_string(), &secret_refs),
                retryable: false,
            }
        })?;
        if let Some(ref token) = cfg.auth_token {
            let mut val = HeaderValue::from_str(&token.bearer_header_value()).map_err(|_| {
                ChatProviderError::Unavailable {
                    reason: "invalid codex auth header".to_string(),
                    retryable: false,
                }
            })?;
            val.set_sensitive(true);
            ws_req.headers_mut().insert(AUTHORIZATION, val);
        }

        let mut ws_cfg = WebSocketConfig::default();
        ws_cfg.max_message_size = Some(cfg.max_frame_bytes);
        ws_cfg.max_frame_size = Some(cfg.max_frame_bytes);

        let connect_wait = remaining_step(cfg.connect_timeout)?;
        let mut ws = super::connect_pinned_ws(ws_req, &validated_addrs, ws_cfg, connect_wait)
            .await
            .map_err(|reason| ChatProviderError::Unavailable {
                reason: redact_secrets(&reason, &secret_refs),
                retryable: true,
            })?;

        // 1. JSON-RPC initialize (with experimentalApi enabled) + initialized handshake.
        let init_msg = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "clientInfo": { "name": "dispatch-server", "version": env!("CARGO_PKG_VERSION") },
                "capabilities": { "experimentalApi": true }
            }
        });
        send_codex_json(
            &mut ws,
            &init_msg,
            remaining_step(cfg.request_timeout)?,
            &secret_refs,
        )
        .await?;
        let _ = read_codex_compact_rpc_response(
            &mut ws,
            1,
            remaining_step(cfg.request_timeout)?,
            &secret_refs,
            false,
        )
        .await?;
        let initialized_note = json!({ "jsonrpc": "2.0", "method": "initialized", "params": {} });
        send_codex_json(
            &mut ws,
            &initialized_note,
            remaining_step(cfg.request_timeout)?,
            &secret_refs,
        )
        .await?;

        // 2. Resume the thread in read-only/untrusted mode first so this WebSocket connection is
        //    subscribed to the thread's notifications. Ignore any pre-compaction token usage
        //    notifications emitted during `thread/resume`, while explicitly rejecting any
        //    unexpected server-to-client RPC requests so the server never stalls waiting for a reply.
        let explicit_cwd = req
            .working_directory
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let _ephemeral_sandbox = if explicit_cwd.is_none() {
            Some(AcpChatSandboxDir::create()?)
        } else {
            None
        };
        let resume_cwd = match explicit_cwd {
            Some(dir) => dir.to_string(),
            None => {
                let sandbox = _ephemeral_sandbox
                    .as_ref()
                    .expect("ephemeral sandbox created when working_directory is absent");
                let canon_work =
                    std::fs::canonicalize(&sandbox.work).unwrap_or_else(|_| sandbox.work.clone());
                canon_work.to_str().map(str::to_string).ok_or_else(|| {
                    ChatProviderError::Unavailable {
                        reason: "Codex ephemeral sandbox path is not valid UTF-8".to_string(),
                        retryable: false,
                    }
                })?
            }
        };
        let resume_req = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "thread/resume",
            "params": {
                "threadId": tid,
                "sandbox": "read-only",
                "approvalPolicy": "untrusted",
                "cwd": resume_cwd,
            }
        });
        send_codex_json(
            &mut ws,
            &resume_req,
            remaining_step(cfg.request_timeout)?,
            &secret_refs,
        )
        .await?;
        let resume_result = read_codex_compact_rpc_response(
            &mut ws,
            2,
            remaining_step(cfg.request_timeout)?,
            &secret_refs,
            true,
        )
        .await?;
        let resolved_thread_id = resume_result
            .get("thread")
            .and_then(|t| t.get("id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&tid)
            .to_string();

        // 3. Trigger native context compaction and stream notifications without dropping frames
        //    that arrive before or immediately after the `id: 3` RPC response, while strictly
        //    correlating outcomes and post-compaction token usage by `compact_turn_id`.
        let compact_req = json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "thread/compact/start",
            "params": {
                "threadId": resolved_thread_id,
            }
        });
        send_codex_json(
            &mut ws,
            &compact_req,
            remaining_step(cfg.request_timeout)?,
            &secret_refs,
        )
        .await?;

        const COMPACT_UNCORRELATED_GRACE: Duration = Duration::from_millis(300);

        let mut tracker = CodexCompactTracker::default();
        let mut grace_deadline: Option<tokio::time::Instant> = None;

        let compact_outcome: Result<(), ChatProviderError> = loop {
            if tracker.should_arm_grace() {
                grace_deadline.get_or_insert_with(|| {
                    (tokio::time::Instant::now() + COMPACT_UNCORRELATED_GRACE).min(deadline)
                });
            } else {
                grace_deadline = None;
            }

            let effective_deadline = grace_deadline.map_or(deadline, |g| g.min(deadline));
            let remaining =
                effective_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break tracker.resolve_on_exit(
                    false,
                    ChatProviderError::Unavailable {
                        reason: "codex compaction timed out".to_string(),
                        retryable: true,
                    },
                );
            }
            match tokio::time::timeout_at(effective_deadline, ws.next()).await {
                Err(_) => {
                    break tracker.resolve_on_exit(
                        false,
                        ChatProviderError::Unavailable {
                            reason: "codex compaction timed out".to_string(),
                            retryable: true,
                        },
                    );
                }
                Ok(None) | Ok(Some(Ok(Message::Close(_)))) => {
                    break tracker.resolve_on_exit(
                        true,
                        ChatProviderError::Unavailable {
                            reason: "codex compaction stream closed before completion".to_string(),
                            retryable: true,
                        },
                    );
                }
                Ok(Some(Err(err))) => {
                    break Err(tracker.resolve_on_transport_error(
                        ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secret_refs),
                            retryable: true,
                        },
                    ));
                }
                Ok(Some(Ok(Message::Ping(payload)))) => {
                    let _ = timeout(
                        Duration::from_secs(2).min(remaining),
                        ws.send(Message::Pong(payload)),
                    )
                    .await;
                }
                Ok(Some(Ok(Message::Text(text)))) => {
                    let Ok(val) = serde_json::from_str::<Value>(&text) else {
                        continue;
                    };
                    // Client-bound JSON-RPC response for `thread/compact/start` (`id: 3`).
                    if val.get("method").is_none()
                        && val.get("id").and_then(Value::as_u64) == Some(3)
                    {
                        if let Some(err) = val.get("error") {
                            if err.get("code").and_then(Value::as_i64) == Some(-32601) {
                                break Err(ChatProviderError::UnsupportedCapability(
                                    "thread/compact/start",
                                ));
                            }
                            let msg = err
                                .get("message")
                                .and_then(Value::as_str)
                                .unwrap_or("codex thread/compact/start failed");
                            if is_codex_handle_expired_error(err) {
                                break Err(ChatProviderError::HandleExpired {
                                    reason: redact_secrets(msg, &secret_refs),
                                });
                            }
                            break Err(ChatProviderError::Unavailable {
                                reason: sanitize_provider_text(msg, &secret_refs),
                                retryable: true,
                            });
                        }
                        let ack_turn_id = val
                            .get("result")
                            .and_then(|r| {
                                r.get("turn")
                                    .and_then(|t| t.get("id"))
                                    .or_else(|| r.get("turnId"))
                                    .or_else(|| r.get("turn_id"))
                            })
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string);
                        if let Some(res) = tracker.on_compact_ack(ack_turn_id) {
                            break res;
                        }
                        continue;
                    }

                    let Some(method) = val.get("method").and_then(Value::as_str) else {
                        continue;
                    };

                    // Fail closed immediately on any unexpected server-to-client RPC request
                    // during compaction so the server never hangs awaiting a client reply.
                    if let Some(rpc_req_id) = val.get("id").filter(|v| !v.is_null()) {
                        let reply = json!({
                            "jsonrpc": "2.0",
                            "id": rpc_req_id,
                            "error": {
                                "code": -32601,
                                "message": "server-to-client requests are declined during context compaction"
                            }
                        });
                        if let Err(err) = send_codex_json(
                            &mut ws,
                            &reply,
                            remaining.min(cfg.request_timeout),
                            &secret_refs,
                        )
                        .await
                        {
                            break Err(err);
                        }
                        continue;
                    }

                    let params = val.get("params").cloned().unwrap_or_else(|| json!({}));
                    let notif_thread_id = params
                        .get("threadId")
                        .or_else(|| params.get("thread_id"))
                        .or_else(|| {
                            params
                                .get("turn")
                                .and_then(|t| t.get("threadId").or_else(|| t.get("thread_id")))
                        })
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    if let Some(ntid) = notif_thread_id
                        && ntid != resolved_thread_id
                    {
                        continue;
                    }

                    let event = match method {
                        "turn/started" => {
                            extract_codex_notif_turn_id(&params).map(CompactEvent::TurnStarted)
                        }
                        "item/started" | "item/completed"
                            if is_codex_context_compaction_item(&params) =>
                        {
                            Some(CompactEvent::CompactionItem {
                                turn_id: extract_codex_notif_turn_id(&params),
                                completed: method == "item/completed",
                            })
                        }
                        "thread/compacted" => Some(CompactEvent::ThreadCompacted(
                            extract_codex_notif_turn_id(&params),
                        )),
                        "thread/tokenUsage/updated" => {
                            extract_codex_token_usage(&params).map(|usage| {
                                CompactEvent::TokenUsage {
                                    turn_id: extract_codex_notif_turn_id(&params),
                                    usage,
                                }
                            })
                        }
                        "turn/completed" => {
                            let status = params
                                .get("turn")
                                .and_then(|t| t.get("status"))
                                .or_else(|| params.get("status"))
                                .and_then(Value::as_str)
                                .unwrap_or("completed");
                            let turn_error = params
                                .get("turn")
                                .and_then(|t| t.get("error"))
                                .or_else(|| params.get("error"))
                                .filter(|v| !v.is_null());
                            let outcome =
                                if matches!(status, "failed" | "interrupted" | "cancelled")
                                    || turn_error.is_some()
                                {
                                    let err_msg = turn_error
                                        .and_then(|e| {
                                            e.as_str().or_else(|| {
                                                e.get("message").and_then(Value::as_str)
                                            })
                                        })
                                        .map(str::trim)
                                        .filter(|s| !s.is_empty())
                                        .map(str::to_string)
                                        .unwrap_or_else(|| {
                                            format!("codex compaction turn {status}")
                                        });
                                    Err(ChatProviderError::Unavailable {
                                        reason: sanitize_provider_text(&err_msg, &secret_refs),
                                        retryable: true,
                                    })
                                } else {
                                    Ok(())
                                };
                            Some(CompactEvent::TurnOutcome {
                                turn_id: extract_codex_notif_turn_id(&params),
                                outcome,
                            })
                        }
                        "turn/failed" | "turn/interrupted" => {
                            let msg = params
                                .get("error")
                                .or_else(|| params.get("reason"))
                                .and_then(Value::as_str)
                                .unwrap_or("codex compaction turn failed");
                            Some(CompactEvent::TurnOutcome {
                                turn_id: extract_codex_notif_turn_id(&params),
                                outcome: Err(ChatProviderError::Unavailable {
                                    reason: sanitize_provider_text(msg, &secret_refs),
                                    retryable: true,
                                }),
                            })
                        }
                        _ => None,
                    };
                    if let Some(ev) = event
                        && let Some(res) = tracker.on_event(ev)
                    {
                        break res;
                    }
                }
                Ok(Some(Ok(_))) => {}
            }
        };

        let _ = timeout(Duration::from_secs(1), ws.close(None)).await;
        compact_outcome?;

        let (used_tokens, max_tokens) = tracker
            .resolved_usage()
            .map(|(used, max)| (Some(used), max))
            .unwrap_or((None, None));

        let mut updated_handle = req.existing_handle;
        if let Value::Object(ref mut map) = updated_handle {
            map.insert("thread_id".to_string(), json!(resolved_thread_id));
        }
        Ok(ChatSessionCompactOutput {
            updated_handle: Some(updated_handle),
            used_tokens,
            max_tokens,
        })
    }
}

const MAX_PRE_ACK_COMPACT_EVENTS: usize = kernel_compact::DEFAULT_PRE_ACK_QUEUE_CAPACITY;
const MAX_TRACKED_COMPACT_TURNS: usize = kernel_compact::DEFAULT_TRACKED_TURNS_CAPACITY;

#[derive(Debug, Clone)]
enum CompactEvent {
    TurnStarted(String),
    CompactionItem {
        turn_id: Option<String>,
        completed: bool,
    },
    ThreadCompacted(Option<String>),
    TokenUsage {
        turn_id: Option<String>,
        usage: (u64, Option<u64>),
    },
    TurnOutcome {
        turn_id: Option<String>,
        outcome: Result<(), ChatProviderError>,
    },
}

const MAX_COMPACT_ID_ALLOC_PROBES: usize =
    MAX_PRE_ACK_COMPACT_EVENTS + MAX_TRACKED_COMPACT_TURNS + 16;

struct CodexCompactTracker {
    core: Box<CodexCompactMachine<MAX_PRE_ACK_COMPACT_EVENTS, MAX_TRACKED_COMPACT_TURNS>>,
    turns: HashMap<String, TurnKey>,
    next_turn_key: u32,
    errors: HashMap<CompactErrorId, ChatProviderError>,
    next_error_id: u32,
    adapter_failure: Option<ChatProviderError>,
}

impl Default for CodexCompactTracker {
    fn default() -> Self {
        Self {
            core: Box::new(CodexCompactMachine::new()),
            turns: HashMap::new(),
            next_turn_key: 1,
            errors: HashMap::new(),
            next_error_id: 1,
            adapter_failure: None,
        }
    }
}

impl CodexCompactTracker {
    fn next_nonzero_u32(val: u32) -> u32 {
        match val.wrapping_add(1) {
            0 => 1,
            next => next,
        }
    }

    fn is_turn_key_occupied(&self, key: TurnKey) -> bool {
        self.core.is_key_live(key) || self.turns.values().any(|&existing| existing == key)
    }

    fn is_error_id_occupied(&self, id: CompactErrorId) -> bool {
        self.core.is_error_id_live(id) || self.errors.contains_key(&id)
    }

    fn peek_free_turn_key_with_probes(&self, max_probes: usize) -> Option<TurnKey> {
        let mut candidate = self.next_turn_key.max(1);
        for _ in 0..max_probes {
            let key = TurnKey(candidate);
            if !self.is_turn_key_occupied(key) {
                return Some(key);
            }
            candidate = Self::next_nonzero_u32(candidate);
        }
        None
    }

    fn intern_turn_id_with_probes(&mut self, id: String, max_probes: usize) -> Option<TurnKey> {
        if let Some(&key) = self.turns.get(&id) {
            return Some(key);
        }
        let key = self.peek_free_turn_key_with_probes(max_probes)?;
        self.next_turn_key = Self::next_nonzero_u32(key.0);
        self.turns.insert(id, key);
        Some(key)
    }

    fn intern_turn_id(&mut self, id: String) -> Option<TurnKey> {
        self.intern_turn_id_with_probes(id, MAX_COMPACT_ID_ALLOC_PROBES)
    }

    fn store_error_with_probes(
        &mut self,
        err: ChatProviderError,
        max_probes: usize,
    ) -> Option<CompactErrorId> {
        let mut candidate = self.next_error_id.max(1);
        for _ in 0..max_probes {
            let id = CompactErrorId(candidate);
            if !self.is_error_id_occupied(id) {
                self.next_error_id = Self::next_nonzero_u32(candidate);
                self.errors.insert(id, err);
                return Some(id);
            }
            candidate = Self::next_nonzero_u32(candidate);
        }
        None
    }

    fn store_error(&mut self, err: ChatProviderError) -> Option<CompactErrorId> {
        self.store_error_with_probes(err, MAX_COMPACT_ID_ALLOC_PROBES)
    }

    fn latch_id_exhaustion_failure(
        &mut self,
        kind: &'static str,
    ) -> Option<Result<(), ChatProviderError>> {
        let err = ChatProviderError::Unavailable {
            reason: format!("codex compaction {kind} allocator exhausted"),
            retryable: true,
        };
        self.adapter_failure = Some(err.clone());
        Some(Err(err))
    }

    fn prune_dead_entries(&mut self) {
        self.turns.retain(|_, key| self.core.is_key_live(*key));
        self.errors.retain(|id, _| self.core.is_error_id_live(*id));
    }

    fn materialize_error(&self, kind: CompactErrorKind) -> ChatProviderError {
        match kind {
            CompactErrorKind::ProviderFailure(id) => {
                self.errors
                    .get(&id)
                    .cloned()
                    .unwrap_or_else(|| ChatProviderError::Unavailable {
                        reason: "codex compaction turn failed".to_string(),
                        retryable: true,
                    })
            }
            CompactErrorKind::PreAckQueueOverflow => ChatProviderError::Unavailable {
                reason: "codex compaction pre-ack event queue overflowed".to_string(),
                retryable: true,
            },
            CompactErrorKind::TurnTableOverflow => ChatProviderError::Unavailable {
                reason: "codex compaction tracked-turn limit exceeded".to_string(),
                retryable: true,
            },
        }
    }

    fn on_event(&mut self, ev: CompactEvent) -> Option<Result<(), ChatProviderError>> {
        if self.adapter_failure.is_some() || self.core.terminal().is_some() {
            return None;
        }
        let kernel_ev = match ev {
            CompactEvent::TurnStarted(id) => {
                let Some(key) = self.intern_turn_id(id) else {
                    return self.latch_id_exhaustion_failure("turn key");
                };
                KernelCompactEvent::TurnStarted(key)
            }
            CompactEvent::CompactionItem { turn_id, completed } => {
                let key = match turn_id {
                    Some(id) => match self.intern_turn_id(id) {
                        Some(k) => Some(k),
                        None => return self.latch_id_exhaustion_failure("turn key"),
                    },
                    None => None,
                };
                KernelCompactEvent::CompactionItem {
                    turn_id: key,
                    completed,
                }
            }
            CompactEvent::ThreadCompacted(turn_id) => {
                let key = match turn_id {
                    Some(id) => match self.intern_turn_id(id) {
                        Some(k) => Some(k),
                        None => return self.latch_id_exhaustion_failure("turn key"),
                    },
                    None => None,
                };
                KernelCompactEvent::ThreadCompacted(key)
            }
            CompactEvent::TokenUsage { turn_id, usage } => {
                let key = match turn_id {
                    Some(id) => {
                        if let Some(&existing) = self.turns.get(&id) {
                            Some(existing)
                        } else if let Some(candidate) =
                            self.peek_free_turn_key_with_probes(MAX_COMPACT_ID_ALLOC_PROBES)
                            && self.core.should_accept_telemetry_for(Some(candidate))
                        {
                            self.intern_turn_id(id)
                        } else {
                            None
                        }
                    }
                    None => None,
                };
                KernelCompactEvent::TokenUsage {
                    turn_id: key,
                    usage: CompactTokenUsage {
                        used_tokens: usage.0,
                        max_tokens: usage.1,
                    },
                }
            }
            CompactEvent::TurnOutcome { turn_id, outcome } => {
                let turn_key = match turn_id {
                    Some(id) => match self.intern_turn_id(id) {
                        Some(k) => Some(k),
                        None => return self.latch_id_exhaustion_failure("turn key"),
                    },
                    None => None,
                };
                let kernel_outcome = match outcome {
                    Ok(()) => CompactTurnOutcome::Ok,
                    Err(err) => match self.store_error(err) {
                        Some(err_id) => CompactTurnOutcome::Err(err_id),
                        None => return self.latch_id_exhaustion_failure("error id"),
                    },
                };
                KernelCompactEvent::TurnOutcome {
                    turn_id: turn_key,
                    outcome: kernel_outcome,
                }
            }
        };
        let res = self.core.on_event(kernel_ev);
        self.prune_dead_entries();
        res.map(|r| r.map_err(|kind| self.materialize_error(kind)))
    }

    fn on_compact_ack(
        &mut self,
        ack_turn_id: Option<String>,
    ) -> Option<Result<(), ChatProviderError>> {
        if self.adapter_failure.is_some()
            || self.core.terminal().is_some()
            || !self.core.is_awaiting_ack()
        {
            return None;
        }
        let key = match ack_turn_id {
            Some(id) => match self.intern_turn_id(id) {
                Some(k) => Some(k),
                None => return self.latch_id_exhaustion_failure("turn key"),
            },
            None => None,
        };
        let res = self.core.on_compact_ack(key);
        self.prune_dead_entries();
        res.map(|r| r.map_err(|kind| self.materialize_error(kind)))
    }

    fn should_arm_grace(&self) -> bool {
        self.adapter_failure.is_none() && self.core.should_arm_grace()
    }

    fn resolve_on_exit(
        &mut self,
        is_close: bool,
        fallback_err: ChatProviderError,
    ) -> Result<(), ChatProviderError> {
        if let Some(err) = self.adapter_failure.clone() {
            return Err(err);
        }
        match self.core.resolve_on_exit(is_close) {
            CompactExitResolution::Ok => Ok(()),
            CompactExitResolution::Failed(kind) => Err(self.materialize_error(kind)),
            CompactExitResolution::Fallback => Err(fallback_err),
        }
    }

    fn resolve_on_transport_error(
        &mut self,
        transport_err: ChatProviderError,
    ) -> ChatProviderError {
        if let Some(err) = self.adapter_failure.clone() {
            return err;
        }
        match self.core.resolve_on_transport_error() {
            CompactTransportResolution::Failed(kind) => self.materialize_error(kind),
            CompactTransportResolution::TransportFallback => transport_err,
        }
    }

    fn resolved_usage(&self) -> Option<(u64, Option<u64>)> {
        self.core
            .resolved_usage()
            .map(|u| (u.used_tokens, u.max_tokens))
    }
}

fn is_codex_context_compaction_item(params: &Value) -> bool {
    params
        .get("item")
        .and_then(|i| i.get("type"))
        .and_then(Value::as_str)
        .is_some_and(|t| {
            t.eq_ignore_ascii_case("contextCompaction")
                || t.eq_ignore_ascii_case("context_compaction")
        })
}

fn extract_codex_notif_turn_id(params: &Value) -> Option<String> {
    params
        .get("turn")
        .and_then(|t| t.get("id"))
        .or_else(|| params.get("turnId"))
        .or_else(|| params.get("turn_id"))
        .or_else(|| {
            params
                .get("item")
                .and_then(|i| i.get("turnId").or_else(|| i.get("turn_id")))
        })
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn is_codex_handle_expired_error(err: &Value) -> bool {
    let code = err.get("code").and_then(Value::as_i64);
    if code == Some(-32601) {
        return false;
    }
    let msg = err
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let lower = msg.to_ascii_lowercase();
    if lower.contains("method not found") {
        return false;
    }
    let data_str = err
        .get("data")
        .map(|d| d.to_string().to_ascii_lowercase())
        .unwrap_or_default();
    if data_str.contains("thread_not_found")
        || data_str.contains("threadnotfound")
        || data_str.contains("session_not_found")
        || data_str.contains("sessionnotfound")
    {
        return true;
    }
    let has_handle_subject = lower.contains("thread")
        || lower.contains("session")
        || lower.contains("conversation")
        || lower.contains("rollout");
    if matches!(code, Some(-32002 | -32001)) && (lower.is_empty() || has_handle_subject) {
        return true;
    }
    if lower.contains("no rollout found") {
        return true;
    }
    let has_missing_or_expired_reason = lower.contains("not found")
        || lower.contains("expired")
        || lower.contains("unknown")
        || lower.contains("invalid")
        || lower.contains("missing")
        || lower.contains("no such")
        || lower.contains("does not exist");
    has_handle_subject && has_missing_or_expired_reason
}

async fn read_codex_compact_rpc_response<S>(
    ws: &mut S,
    expected_id: u64,
    wait: Duration,
    secrets: &[&str],
    allow_handle_expired: bool,
) -> Result<Value, ChatProviderError>
where
    S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>>
        + SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error>
        + Unpin,
{
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(ChatProviderError::Unavailable {
                reason: "codex RPC timed out".to_string(),
                retryable: true,
            });
        }
        match timeout(remaining, ws.next()).await {
            Err(_) => {
                return Err(ChatProviderError::Unavailable {
                    reason: "codex RPC timed out".to_string(),
                    retryable: true,
                });
            }
            Ok(Some(Ok(Message::Ping(payload)))) => {
                let _ = timeout(
                    Duration::from_secs(2).min(remaining),
                    ws.send(Message::Pong(payload)),
                )
                .await;
            }
            Ok(Some(Ok(Message::Close(_)))) | Ok(None) => {
                return Err(ChatProviderError::Unavailable {
                    reason: "codex websocket closed unexpectedly".to_string(),
                    retryable: true,
                });
            }
            Ok(Some(Ok(Message::Text(text)))) => {
                let Ok(val) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                if val.get("method").is_some() {
                    // Fail closed immediately on any unexpected server-to-client RPC request
                    // during handshake so an upstream server awaiting a reply never stalls.
                    if let Some(rpc_req_id) = val.get("id").filter(|v| !v.is_null()) {
                        let reply = json!({
                            "jsonrpc": "2.0",
                            "id": rpc_req_id,
                            "error": {
                                "code": -32601,
                                "message": "server-to-client requests are declined during context compaction"
                            }
                        });
                        send_codex_json(ws, &reply, remaining, secrets).await?;
                    }
                    continue;
                }
                if val.get("id").and_then(Value::as_u64) != Some(expected_id) {
                    continue;
                }
                if let Some(err) = val.get("error") {
                    let msg = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("codex RPC error");
                    if allow_handle_expired && is_codex_handle_expired_error(err) {
                        return Err(ChatProviderError::HandleExpired {
                            reason: redact_secrets(msg, secrets),
                        });
                    }
                    return Err(ChatProviderError::Unavailable {
                        reason: redact_secrets(msg, secrets),
                        retryable: true,
                    });
                }
                return Ok(val.get("result").cloned().unwrap_or_else(|| json!({})));
            }
            Ok(Some(Ok(_))) => continue,
            Ok(Some(Err(err))) => {
                return Err(ChatProviderError::Unavailable {
                    reason: redact_secrets(&err.to_string(), secrets),
                    retryable: true,
                });
            }
        }
    }
}

async fn read_codex_rpc_response<S>(
    ws: &mut S,
    expected_id: u64,
    wait: Duration,
    secrets: &[&str],
    allow_handle_expired: bool,
) -> Result<Value, ChatProviderError>
where
    S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(ChatProviderError::Unavailable {
                reason: "codex RPC timed out".to_string(),
                retryable: true,
            });
        }
        match timeout(remaining, ws.next()).await {
            Err(_) => {
                return Err(ChatProviderError::Unavailable {
                    reason: "codex RPC timed out".to_string(),
                    retryable: true,
                });
            }
            Ok(Some(Ok(Message::Text(text)))) => {
                let Ok(val) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                if val.get("method").is_some()
                    || val.get("id").and_then(Value::as_u64) != Some(expected_id)
                {
                    continue;
                }
                if let Some(err) = val.get("error") {
                    let msg = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("codex RPC error");
                    if allow_handle_expired && is_codex_handle_expired_error(err) {
                        return Err(ChatProviderError::HandleExpired {
                            reason: redact_secrets(msg, secrets),
                        });
                    }
                    return Err(ChatProviderError::Unavailable {
                        reason: redact_secrets(msg, secrets),
                        retryable: true,
                    });
                }
                return Ok(val.get("result").cloned().unwrap_or_else(|| json!({})));
            }
            Ok(Some(Ok(_))) => continue,
            Ok(Some(Err(err))) => {
                return Err(ChatProviderError::Unavailable {
                    reason: redact_secrets(&err.to_string(), secrets),
                    retryable: true,
                });
            }
            Ok(None) => {
                return Err(ChatProviderError::Unavailable {
                    reason: "codex websocket closed unexpectedly".to_string(),
                    retryable: true,
                });
            }
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Cursor Cloud Outbound HTTPS Chat Provider
// ---------------------------------------------------------------------------

/// First-class Cursor Cloud `/v0/agents` chat provider with honest poll-based capabilities.
pub struct CursorCloudChatProvider {
    config: Option<CursorCloudAdapterConfig>,
    base_url: Option<url::Url>,
    models: Vec<String>,
    active_cancels: ActiveWatchCancels,
}

impl fmt::Debug for CursorCloudChatProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CursorCloudChatProvider")
            .field("configured", &self.config.is_some())
            .field("models", &self.models)
            .finish()
    }
}

impl CursorCloudChatProvider {
    pub fn unconfigured() -> Self {
        Self {
            config: None,
            base_url: None,
            models: vec!["cursor-cloud-default".to_string()],
            active_cancels: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    pub fn new(config: CursorCloudAdapterConfig) -> Result<Self, ChatProviderError> {
        let base_url = config
            .validate()
            .map_err(|err| ChatProviderError::Unavailable {
                reason: err.to_string(),
                retryable: false,
            })?;
        // Validate timeout and user-agent eagerly on construction; each turn builds a freshly
        // DNS-pinned client via `build_pinned_cursor_http_client`.
        let _ = build_secure_http_client(config.request_timeout, &config.user_agent).map_err(
            |err| ChatProviderError::Unavailable {
                reason: err.to_string(),
                retryable: false,
            },
        )?;
        Ok(Self {
            config: Some(config),
            base_url: Some(base_url),
            models: vec!["cursor-cloud-default".to_string()],
            active_cancels: Arc::new(StdMutex::new(HashMap::new())),
        })
    }

    /// Honest capabilities reflecting outbound `/v0/agents` HTTPS dispatch with multi-turn
    /// `/v0/agents/{id}/followup` session resume and `/conversation` retrieval.
    pub const CAPABILITIES: HarnessCapabilities = HarnessCapabilities {
        supports_streaming: false,
        supports_session_resume: true,
        supports_mcp: false,
        supports_steer: false,
        supports_interrupt: true,
        supports_worktree_edits: false,
        supports_native_compact: false,
    };
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct CursorConversationWatermark {
    last_assistant_message_id: Option<String>,
    assistant_message_count: usize,
    message_count: usize,
    latest_assistant_text: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct CursorBaselineWatermark {
    last_assistant_message_id: Option<String>,
    assistant_message_count: Option<usize>,
    message_count: Option<usize>,
}

impl CursorBaselineWatermark {
    fn from_handle(val: &Value) -> Self {
        Self {
            last_assistant_message_id: val
                .get("last_assistant_message_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            assistant_message_count: val
                .get("assistant_message_count")
                .and_then(Value::as_u64)
                .map(|n| n as usize),
            message_count: val
                .get("message_count")
                .and_then(Value::as_u64)
                .map(|n| n as usize),
        }
    }

    fn has_watermark(&self) -> bool {
        self.last_assistant_message_id.is_some()
            || self.assistant_message_count.is_some()
            || self.message_count.is_some()
    }

    fn is_advanced_by(&self, current: &CursorConversationWatermark) -> bool {
        if current.latest_assistant_text.is_none() {
            return false;
        }
        if let (Some(prev_id), Some(cur_id)) = (
            self.last_assistant_message_id.as_deref(),
            current.last_assistant_message_id.as_deref(),
        ) && cur_id != prev_id
        {
            return true;
        }
        if let Some(prev_count) = self.assistant_message_count
            && current.assistant_message_count > prev_count
        {
            return true;
        }
        if self.last_assistant_message_id.is_none()
            && self.assistant_message_count.is_none()
            && let Some(prev_msgs) = self.message_count
        {
            return current.message_count > prev_msgs;
        }
        false
    }
}

fn is_cursor_user_message(msg: &Value) -> bool {
    msg.get("type").and_then(Value::as_str).is_some_and(|t| {
        let lower = t.trim().to_ascii_lowercase();
        lower == "user_message" || lower == "user"
    }) || msg
        .get("role")
        .and_then(Value::as_str)
        .is_some_and(|r| r.trim().eq_ignore_ascii_case("user"))
}

fn is_cursor_assistant_message(msg: &Value) -> bool {
    msg.get("type").and_then(Value::as_str).is_some_and(|t| {
        let lower = t.trim().to_ascii_lowercase();
        lower == "assistant_message" || lower == "assistant"
    }) || msg
        .get("role")
        .and_then(Value::as_str)
        .is_some_and(|r| r.trim().eq_ignore_ascii_case("assistant"))
}

/// Extracts message counts, last assistant message ID, and the latest non-empty assistant reply
/// from a Cursor Cloud `GET /v0/agents/{id}/conversation` payload.
///
/// The reverse scan breaks immediately upon encountering a user message before any assistant
/// message so a follow-up turn never replays a prior turn's assistant answer.
fn extract_cursor_conversation_watermark(val: &Value) -> Option<CursorConversationWatermark> {
    let messages = val
        .get("messages")
        .and_then(Value::as_array)
        .or_else(|| val.as_array())?;
    let mut assistant_message_count = 0usize;
    let mut last_assistant_message_id: Option<String> = None;
    for msg in messages {
        if is_cursor_assistant_message(msg) {
            assistant_message_count += 1;
            if let Some(id) = msg
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                last_assistant_message_id = Some(id.to_string());
            }
        }
    }
    let mut latest_assistant_text = None;
    for msg in messages.iter().rev() {
        if is_cursor_user_message(msg) {
            break;
        }
        if !is_cursor_assistant_message(msg) {
            continue;
        }
        let text = msg
            .get("text")
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| msg.get("content").and_then(extract_acp_content_text));
        if let Some(t) = text
            && !t.trim().is_empty()
        {
            latest_assistant_text = Some(t);
            break;
        }
    }
    Some(CursorConversationWatermark {
        last_assistant_message_id,
        assistant_message_count,
        message_count: messages.len(),
        latest_assistant_text,
    })
}

/// Extracts the latest non-empty assistant reply from a Cursor Cloud
/// `GET /v0/agents/{id}/conversation` payload, returning `None` if a user message appears after
/// the latest assistant message.
#[cfg(test)]
fn extract_cursor_conversation_reply(val: &Value) -> Option<String> {
    extract_cursor_conversation_watermark(val).and_then(|w| w.latest_assistant_text)
}

async fn read_bounded_cancellable_error_snippet(
    resp: &mut reqwest::Response,
    cancel_rx: &mut watch::Receiver<bool>,
    deadline: tokio::time::Instant,
    secrets: &[&str],
) -> Result<String, ChatProviderError> {
    let remaining = deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .min(Duration::from_secs(5));
    if remaining.is_zero() {
        return Ok("error body read timed out".to_string());
    }
    tokio::select! {
        _ = cancel_rx.changed() => Err(ChatProviderError::Interrupted {
            partial_text: None,
            reason: "interrupted by owner".to_string(),
        }),
        res = timeout(remaining, read_redacted_error_snippet(resp, secrets)) => match res {
            Ok(snippet) => Ok(sanitize_provider_text(&snippet, secrets)),
            Err(_) => Ok("error body read timed out".to_string()),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn fetch_cursor_conversation(
    client: &reqwest::Client,
    base_url: &url::Url,
    remote_id: &str,
    auth_val: &HeaderValue,
    max_response_bytes: usize,
    cancel_rx: &mut watch::Receiver<bool>,
    deadline: tokio::time::Instant,
    secrets: &[&str],
) -> Result<Option<CursorConversationWatermark>, ChatProviderError> {
    let conv_remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if conv_remaining.is_zero() {
        return Ok(None);
    }
    let Ok(conv_url) = build_session_url(
        base_url,
        &["v0", "agents"],
        remote_id,
        &["conversation"],
        RuntimeKind::CursorCloud,
    ) else {
        return Ok(None);
    };
    let conv_fut = client
        .get(conv_url)
        .header(AUTHORIZATION, auth_val.clone())
        .send();
    let conv_resp = tokio::select! {
        _ = cancel_rx.changed() => {
            return Err(ChatProviderError::Interrupted {
                partial_text: None,
                reason: "interrupted by owner".to_string(),
            });
        }
        res = timeout(conv_remaining, conv_fut) => res.ok().and_then(Result::ok),
    };
    let Some(mut resp) = conv_resp else {
        return Ok(None);
    };
    if !resp.status().is_success() {
        return Ok(None);
    }
    let conv_body_rem = deadline.saturating_duration_since(tokio::time::Instant::now());
    if conv_body_rem.is_zero() {
        return Ok(None);
    }
    let conv_bytes = tokio::select! {
        _ = cancel_rx.changed() => {
            return Err(ChatProviderError::Interrupted {
                partial_text: None,
                reason: "interrupted by owner".to_string(),
            });
        }
        res = timeout(
            conv_body_rem,
            read_bounded_http_body(
                &mut resp,
                max_response_bytes,
                RuntimeKind::CursorCloud,
                secrets,
            ),
        ) => res.ok().and_then(Result::ok),
    };
    let Some(bytes) = conv_bytes else {
        return Ok(None);
    };
    let Ok(conv_val) = serde_json::from_slice::<Value>(&bytes) else {
        return Ok(None);
    };
    Ok(extract_cursor_conversation_watermark(&conv_val))
}

#[async_trait]
impl HarnessProvider for CursorCloudChatProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        RuntimeKind::CursorCloud
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: RuntimeKind::CursorCloud,
            provider_id: "cursor-cloud-agents".to_string(),
            display_name: "Cursor Cloud".to_string(),
            configured: self.config.is_some(),
            models: self.models.clone(),
            capabilities: Self::CAPABILITIES,
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        let (Some(cfg), Some(base_url)) = (self.config.as_ref(), self.base_url.as_ref()) else {
            return Err(ChatProviderError::Unconfigured);
        };
        let secrets = [cfg.api_key.expose()];
        let pinned_client = super::build_pinned_cursor_http_client(
            base_url,
            cfg.request_timeout,
            &cfg.user_agent,
            cfg.enforce_public_api_ip,
            &cfg.allowed_api_hosts,
        )
        .await
        .map_err(|reason| ChatProviderError::Unavailable {
            reason: redact_secrets(&reason, &secrets),
            retryable: false,
        })?;
        let client: &reqwest::Client = &pinned_client;
        let mut auth_val =
            HeaderValue::from_str(&cfg.api_key.bearer_header_value()).map_err(|_| {
                ChatProviderError::Unavailable {
                    reason: "invalid cursor cloud API key header".to_string(),
                    retryable: false,
                }
            })?;
        auth_val.set_sensitive(true);

        // Require exact `repository` and `base_ref` equality before resuming a persisted handle.
        let mut existing_handle_match: Option<(String, CursorBaselineWatermark)> = None;
        if let Some(v) = req.existing_handle.as_ref()
            && v.get("provider").and_then(Value::as_str) == Some("cursor_cloud")
            && v.get("repository").and_then(Value::as_str) == req.repository.as_deref()
            && v.get("base_ref").and_then(Value::as_str) == req.base_ref.as_deref()
        {
            match v
                .get("agent_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(agent_id) => {
                    existing_handle_match = Some((
                        agent_id.to_string(),
                        CursorBaselineWatermark::from_handle(v),
                    ));
                }
                None => {
                    return Err(ChatProviderError::HandleExpired {
                        reason: "persisted cursor cloud handle omitted valid agent_id".to_string(),
                    });
                }
            }
        }
        let resumed_session = existing_handle_match.is_some();

        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        let key = (req.session_id.clone(), req.turn_id.clone());
        {
            let mut map = self
                .active_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.insert(key.clone(), cancel_tx);
        }
        let _active_guard = MapEntryGuard {
            map: Arc::clone(&self.active_cancels),
            key,
        };

        let stop_remote = |base_url: &url::Url,
                           remote_id: &str,
                           client: &reqwest::Client,
                           auth_val: &HeaderValue| {
            let stop_url = build_session_url(
                base_url,
                &["v0", "agents"],
                remote_id,
                &["stop"],
                RuntimeKind::CursorCloud,
            )
            .ok();
            let client = client.clone();
            let auth_val = auth_val.clone();
            async move {
                if let Some(url) = stop_url {
                    let _ = timeout(
                        Duration::from_secs(5),
                        client.post(url).header(AUTHORIZATION, auth_val).send(),
                    )
                    .await;
                }
            }
        };

        let deadline = tokio::time::Instant::now() + req.timeout;
        let prompt_text = build_harness_prompt(&req);

        let (remote_id, parsed, baseline) = if let Some((prev_agent_id, baseline)) =
            existing_handle_match
        {
            let followup_url = build_session_url(
                base_url,
                &["v0", "agents"],
                &prev_agent_id,
                &["followup"],
                RuntimeKind::CursorCloud,
            )
            .map_err(|err| ChatProviderError::HandleExpired {
                reason: format!("invalid persisted cursor cloud agent_id: {err}"),
            })?;
            let followup_body = json!({
                "prompt": { "text": prompt_text }
            });
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(ChatProviderError::Unavailable {
                    reason: "cursor cloud followup request timed out".to_string(),
                    retryable: true,
                });
            }
            let send_fut = client
                .post(followup_url)
                .header(AUTHORIZATION, auth_val.clone())
                .json(&followup_body)
                .send();
            let mut resp = tokio::select! {
                _ = cancel_rx.changed() => {
                    stop_remote(base_url, &prev_agent_id, client, &auth_val).await;
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(remaining, send_fut) => match res {
                    Err(_) => {
                        stop_remote(base_url, &prev_agent_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud followup request timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(r)) => r,
                }
            };
            if !resp.status().is_success() {
                let status = resp.status().as_u16();
                let snippet = read_bounded_cancellable_error_snippet(
                    &mut resp,
                    &mut cancel_rx,
                    deadline,
                    &secrets,
                )
                .await?;
                // Only 404/410 indicate a permanently gone/expired agent handle. HTTP 409 means
                // the existing agent is busy/conflicting and MUST NOT cold-start a duplicate agent.
                if matches!(status, 404 | 410) {
                    return Err(ChatProviderError::HandleExpired {
                        reason: format!("cursor cloud followup HTTP {status}: {snippet}"),
                    });
                }
                return Err(ChatProviderError::Unavailable {
                    reason: format!("cursor cloud followup HTTP {status}: {snippet}"),
                    retryable: status >= 500 || status == 429 || status == 409,
                });
            }
            let body_remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let raw_bytes = tokio::select! {
                _ = cancel_rx.changed() => {
                    stop_remote(base_url, &prev_agent_id, client, &auth_val).await;
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(
                    body_remaining,
                    read_bounded_http_body(
                        &mut resp,
                        cfg.max_response_bytes,
                        RuntimeKind::CursorCloud,
                        &secrets,
                    ),
                ) => match res {
                    Err(_) => {
                        stop_remote(base_url, &prev_agent_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud followup response timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        stop_remote(base_url, &prev_agent_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(bytes)) => bytes,
                }
            };
            let parsed = if raw_bytes.iter().all(|b| b.is_ascii_whitespace()) {
                json!({ "id": prev_agent_id })
            } else {
                match serde_json::from_slice::<Value>(&raw_bytes) {
                    Ok(v) => v,
                    Err(_) => {
                        stop_remote(base_url, &prev_agent_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud followup returned invalid JSON".to_string(),
                            retryable: true,
                        });
                    }
                }
            };
            let resolved_id = parsed
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&prev_agent_id)
                .to_string();
            (resolved_id, parsed, baseline)
        } else {
            let mut launch_url = base_url.clone();
            {
                let mut segs =
                    launch_url
                        .path_segments_mut()
                        .map_err(|_| ChatProviderError::Unavailable {
                            reason: "cursor cloud base URL cannot hold path segments".to_string(),
                            retryable: false,
                        })?;
                segs.pop_if_empty();
                segs.push("v0");
                segs.push("agents");
            }

            let mut body = serde_json::Map::new();
            body.insert("prompt".to_string(), json!({ "text": prompt_text }));
            body.insert("target".to_string(), json!({ "autoCreatePr": false }));
            if let Some(ref repo) = req.repository {
                let repo_url = normalize_cursor_repository(Some(repo.as_str())).map_err(|err| {
                    ChatProviderError::Unavailable {
                        reason: err.to_string(),
                        retryable: false,
                    }
                })?;
                let mut source = serde_json::Map::new();
                source.insert("repository".to_string(), Value::String(repo_url));
                if let Some(ref base_ref) = req.base_ref {
                    source.insert("ref".to_string(), Value::String(base_ref.clone()));
                }
                body.insert("source".to_string(), Value::Object(source));
            }

            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(ChatProviderError::Unavailable {
                    reason: "cursor cloud launch request timed out".to_string(),
                    retryable: true,
                });
            }
            let send_fut = client
                .post(launch_url)
                .header(AUTHORIZATION, auth_val.clone())
                .json(&Value::Object(body))
                .send();
            let mut resp = tokio::select! {
                _ = cancel_rx.changed() => {
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(remaining, send_fut) => match res {
                    Err(_) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud launch request timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(r)) => r,
                }
            };

            if !resp.status().is_success() {
                let status = resp.status().as_u16();
                let snippet = read_bounded_cancellable_error_snippet(
                    &mut resp,
                    &mut cancel_rx,
                    deadline,
                    &secrets,
                )
                .await?;
                return Err(ChatProviderError::Unavailable {
                    reason: format!("cursor cloud HTTP {status}: {snippet}"),
                    retryable: status >= 500 || status == 429,
                });
            }

            let body_remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let raw_bytes = tokio::select! {
                _ = cancel_rx.changed() => {
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(
                    body_remaining,
                    read_bounded_http_body(
                        &mut resp,
                        cfg.max_response_bytes,
                        RuntimeKind::CursorCloud,
                        &secrets,
                    ),
                ) => match res {
                    Err(_) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud launch body timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(bytes)) => bytes,
                }
            };
            let parsed: Value =
                serde_json::from_slice(&raw_bytes).map_err(|_| ChatProviderError::Unavailable {
                    reason: "cursor cloud returned invalid JSON".to_string(),
                    retryable: true,
                })?;

            let remote_id = parsed
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| ChatProviderError::Unavailable {
                    reason: "cursor cloud launch response omitted agent id".to_string(),
                    retryable: true,
                })?
                .to_string();
            (remote_id, parsed, CursorBaselineWatermark::default())
        };

        // Emit `TurnStarted` only after `/followup` or `/v0/agents` launch succeeds so
        // `HandleExpired` retries never emit duplicate `TurnStarted` events.
        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: RuntimeKind::CursorCloud,
                model: req.model.clone(),
                resumed_session,
            })
            .await;

        let status_url = build_session_url(
            base_url,
            &["v0", "agents"],
            &remote_id,
            &[],
            RuntimeKind::CursorCloud,
        )
        .map_err(|err| ChatProviderError::Unavailable {
            reason: err.to_string(),
            retryable: false,
        })?;

        let parse_terminal = |val: &Value| -> Option<Result<String, ChatProviderError>> {
            let status_upper = val
                .get("status")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_ascii_uppercase())?;
            let raw_text = val
                .get("summary")
                .or_else(|| val.get("message"))
                .or_else(|| val.get("error"))
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| {
                    format!("Cursor Cloud run `{remote_id}` finished ({status_upper}).")
                });
            let safe_text = sanitize_provider_text(&raw_text, &secrets);
            match status_upper.as_str() {
                "FINISHED" | "COMPLETED" | "SUCCEEDED" => Some(Ok(safe_text)),
                "CANCELLED" | "CANCELED" | "STOPPED" | "EXPIRED" => {
                    Some(Err(ChatProviderError::Interrupted {
                        partial_text: Some(safe_text),
                        reason: format!("cursor cloud run {status_upper}"),
                    }))
                }
                "FAILED" | "ERROR" => Some(Err(ChatProviderError::Unavailable {
                    reason: safe_text,
                    retryable: false,
                })),
                _ => None,
            }
        };

        let mut latest_payload = parsed;
        let mut poll_interval = Duration::from_millis(250);
        let mut saw_non_terminal = !resumed_session;
        let mut stale_finished_since: Option<tokio::time::Instant> = None;
        let stale_finished_grace = cfg
            .request_timeout
            .min(Duration::from_secs(15))
            .min(req.timeout);

        let (final_reply, final_watermark) = loop {
            if *cancel_rx.borrow() || cancel_rx.has_changed().unwrap_or(false) {
                stop_remote(base_url, &remote_id, client, &auth_val).await;
                return Err(ChatProviderError::Interrupted {
                    partial_text: None,
                    reason: "interrupted by owner".to_string(),
                });
            }
            match parse_terminal(&latest_payload) {
                Some(Err(err)) => return Err(err),
                Some(Ok(summary_text)) => {
                    let conv = match fetch_cursor_conversation(
                        client,
                        base_url,
                        &remote_id,
                        &auth_val,
                        cfg.max_response_bytes,
                        &mut cancel_rx,
                        deadline,
                        &secrets,
                    )
                    .await
                    {
                        Ok(wm) => wm,
                        Err(err) => {
                            stop_remote(base_url, &remote_id, client, &auth_val).await;
                            return Err(err);
                        }
                    };
                    if !resumed_session {
                        let reply = conv
                            .as_ref()
                            .and_then(|wm| wm.latest_assistant_text.as_deref())
                            .map(|raw| sanitize_provider_text(raw, &secrets))
                            .filter(|clean| !clean.trim().is_empty())
                            .unwrap_or(summary_text);
                        break (reply, conv);
                    }
                    // After `/followup`, guard against stale `"FINISHED"` status and stale Turn 1
                    // `/conversation` payloads before accepting completion.
                    match conv {
                        Some(wm)
                            if wm.latest_assistant_text.is_some()
                                && (baseline.is_advanced_by(&wm)
                                    || (!baseline.has_watermark() && saw_non_terminal)) =>
                        {
                            let reply = wm
                                .latest_assistant_text
                                .as_deref()
                                .map(|raw| sanitize_provider_text(raw, &secrets))
                                .filter(|clean| !clean.trim().is_empty())
                                .unwrap_or(summary_text);
                            break (reply, Some(wm));
                        }
                        None if saw_non_terminal => {
                            // `/conversation` endpoint unavailable (e.g. 404), but we observed a
                            // non-terminal transition after `/followup`, so fall back to summary.
                            break (summary_text, None);
                        }
                        _ => {
                            let started =
                                *stale_finished_since.get_or_insert_with(tokio::time::Instant::now);
                            if started.elapsed() >= stale_finished_grace {
                                stop_remote(base_url, &remote_id, client, &auth_val).await;
                                return Err(ChatProviderError::Unavailable {
                                    reason: "cursor cloud followup remained in stale FINISHED state without a newer assistant reply".to_string(),
                                    retryable: true,
                                });
                            }
                        }
                    }
                }
                None => {
                    if latest_payload
                        .get("status")
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.trim().is_empty())
                    {
                        saw_non_terminal = true;
                        stale_finished_since = None;
                    }
                }
            }

            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                stop_remote(base_url, &remote_id, client, &auth_val).await;
                return Err(ChatProviderError::Unavailable {
                    reason: "cursor cloud chat turn timed out waiting for terminal status"
                        .to_string(),
                    retryable: true,
                });
            }

            let sleep_for = poll_interval.min(remaining);
            tokio::select! {
                _ = cancel_rx.changed() => {
                    stop_remote(base_url, &remote_id, client, &auth_val).await;
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                _ = tokio::time::sleep(sleep_for) => {}
            }
            poll_interval = (poll_interval * 2).min(Duration::from_secs(2));

            let poll_remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if poll_remaining.is_zero() {
                stop_remote(base_url, &remote_id, client, &auth_val).await;
                return Err(ChatProviderError::Unavailable {
                    reason: "cursor cloud chat turn timed out waiting for terminal status"
                        .to_string(),
                    retryable: true,
                });
            }

            let poll_fut = client
                .get(status_url.clone())
                .header(AUTHORIZATION, auth_val.clone())
                .send();
            let mut poll_resp = tokio::select! {
                _ = cancel_rx.changed() => {
                    stop_remote(base_url, &remote_id, client, &auth_val).await;
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(poll_remaining, poll_fut) => match res {
                    Err(_) => {
                        stop_remote(base_url, &remote_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud poll request timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        stop_remote(base_url, &remote_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(resp)) => resp,
                }
            };
            if !poll_resp.status().is_success() {
                let status = poll_resp.status().as_u16();
                let snippet = match read_bounded_cancellable_error_snippet(
                    &mut poll_resp,
                    &mut cancel_rx,
                    deadline,
                    &secrets,
                )
                .await
                {
                    Ok(s) => s,
                    Err(err) => {
                        stop_remote(base_url, &remote_id, client, &auth_val).await;
                        return Err(err);
                    }
                };
                stop_remote(base_url, &remote_id, client, &auth_val).await;
                return Err(ChatProviderError::Unavailable {
                    reason: format!("cursor cloud poll HTTP {status}: {snippet}"),
                    retryable: status >= 500 || status == 429,
                });
            }
            let body_remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if body_remaining.is_zero() {
                stop_remote(base_url, &remote_id, client, &auth_val).await;
                return Err(ChatProviderError::Unavailable {
                    reason: "cursor cloud poll body timed out".to_string(),
                    retryable: true,
                });
            }
            let poll_bytes = tokio::select! {
                _ = cancel_rx.changed() => {
                    stop_remote(base_url, &remote_id, client, &auth_val).await;
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(
                    body_remaining,
                    read_bounded_http_body(
                        &mut poll_resp,
                        cfg.max_response_bytes,
                        RuntimeKind::CursorCloud,
                        &secrets,
                    ),
                ) => match res {
                    Err(_) => {
                        stop_remote(base_url, &remote_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud poll body timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        stop_remote(base_url, &remote_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(bytes)) => bytes,
                }
            };
            latest_payload = match serde_json::from_slice(&poll_bytes) {
                Ok(val) => val,
                Err(_) => {
                    stop_remote(base_url, &remote_id, client, &auth_val).await;
                    return Err(ChatProviderError::Unavailable {
                        reason: "cursor cloud poll returned invalid JSON".to_string(),
                        retryable: true,
                    });
                }
            };
        };

        let _ = event_tx
            .send(ChatTurnEvent::DeltaText {
                delta: final_reply.clone(),
            })
            .await;

        let mut handle_obj = serde_json::Map::new();
        handle_obj.insert("provider".to_string(), json!("cursor_cloud"));
        handle_obj.insert("agent_id".to_string(), json!(remote_id));
        handle_obj.insert("repository".to_string(), json!(req.repository));
        handle_obj.insert("base_ref".to_string(), json!(req.base_ref));
        if let Some(wm) = final_watermark {
            if let Some(last_id) = wm.last_assistant_message_id {
                handle_obj.insert("last_assistant_message_id".to_string(), json!(last_id));
            }
            handle_obj.insert(
                "assistant_message_count".to_string(),
                json!(wm.assistant_message_count),
            );
            handle_obj.insert("message_count".to_string(), json!(wm.message_count));
        } else {
            if let Some(last_id) = baseline.last_assistant_message_id {
                handle_obj.insert("last_assistant_message_id".to_string(), json!(last_id));
            }
            if let Some(ac) = baseline.assistant_message_count {
                handle_obj.insert("assistant_message_count".to_string(), json!(ac));
            }
            if let Some(mc) = baseline.message_count {
                handle_obj.insert("message_count".to_string(), json!(mc));
            }
        }

        Ok(ChatProviderTurnOutput {
            new_handle: Some(Value::Object(handle_obj)),
            final_text: Some(final_reply),
            model: req.model,
            interrupted: false,
        })
    }

    async fn steer_turn(
        &self,
        _session_id: &ChatSessionId,
        _turn_id: &ChatTurnId,
        _guidance: &str,
    ) -> Result<(), ChatProviderError> {
        Err(ChatProviderError::UnsupportedCapability(
            "cursor cloud provider does not support mid-turn steer",
        ))
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        _reason: &str,
    ) -> Result<(), ChatProviderError> {
        let map = self
            .active_cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(tx) = map.get(&(session_id.clone(), turn_id.clone())) else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        let _ = tx.send(true);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 4. Deterministic MockHarnessProvider for Unit & Integration Tests
// ---------------------------------------------------------------------------

/// Scripted per-turn outcome for [`MockHarnessProvider`].
#[derive(Clone)]
pub enum MockTurnBehavior {
    /// Emits `events`, optionally sleeps `delay`, and completes with `final_text` and `new_handle`.
    Complete {
        events: Vec<ChatTurnEvent>,
        final_text: String,
        model: Option<String>,
        new_handle: Option<Value>,
        delay: Duration,
    },
    /// Fails with [`ChatProviderError::HandleExpired`] so the engine exercises handle-recreation.
    ExpireHandleOnce { reason: String },
    /// Emits `initial_events`, waits until steered or interrupted (or `max_wait` elapses), and
    /// appends any received steer guidance or partial text on interrupt.
    WaitForControl {
        initial_events: Vec<ChatTurnEvent>,
        partial_text: String,
        max_wait: Duration,
        new_handle: Option<Value>,
    },
    /// Fails with [`ChatProviderError::Unavailable`].
    Fail { reason: String, retryable: bool },
}

/// Recorded call metadata captured by [`MockHarnessProvider`] for test assertions.
#[derive(Debug, Clone)]
pub struct RecordedMockTurnCall {
    pub session_id: ChatSessionId,
    pub turn_id: ChatTurnId,
    pub turn_seq: i64,
    pub prompt: String,
    pub effective_autonomy: ChatAutonomyMode,
    pub working_directory: Option<String>,
    pub existing_handle: Option<Value>,
    pub has_mcp_bridge: bool,
    pub mcp_extra_env: BTreeMap<String, String>,
}

/// Scripted native-compaction behavior for [`MockHarnessProvider`].
#[derive(Debug, Clone)]
pub enum MockCompactBehavior {
    Succeed(ChatSessionCompactOutput),
    Unsupported,
    HandleExpired { reason: String },
    Unavailable { reason: String, retryable: bool },
    Unconfigured,
}

/// Recorded invocation of [`MockHarnessProvider::compact_session`].
#[derive(Debug, Clone)]
pub struct RecordedMockCompactCall {
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub existing_handle: Value,
    pub working_directory: Option<String>,
}

enum MockControl {
    Steer(String),
    Interrupt(String),
}

/// Rich deterministic [`HarnessProvider`] implementation for integration and unit testing.
pub struct MockHarnessProvider {
    runtime_kind: RuntimeKind,
    capabilities: HarnessCapabilities,
    models: Vec<String>,
    script: Arc<StdMutex<VecDeque<MockTurnBehavior>>>,
    default_behavior: MockTurnBehavior,
    calls: Arc<StdMutex<Vec<RecordedMockTurnCall>>>,
    steers: Arc<StdMutex<Vec<(ChatSessionId, ChatTurnId, String)>>>,
    active_controls: ActiveMockControls,
    compact_script: Arc<StdMutex<VecDeque<MockCompactBehavior>>>,
    compact_calls: Arc<StdMutex<Vec<RecordedMockCompactCall>>>,
    evicted_sessions: Arc<StdMutex<Vec<(OrgId, ChatSessionId)>>>,
}

impl fmt::Debug for MockHarnessProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MockHarnessProvider")
            .field("runtime_kind", &self.runtime_kind)
            .field("capabilities", &self.capabilities)
            .finish()
    }
}

impl MockHarnessProvider {
    pub fn new(runtime_kind: RuntimeKind, capabilities: HarnessCapabilities) -> Self {
        Self {
            runtime_kind,
            capabilities,
            models: vec!["mock-model-v1".to_string()],
            script: Arc::new(StdMutex::new(VecDeque::new())),
            default_behavior: MockTurnBehavior::Complete {
                events: Vec::new(),
                final_text: "Mock turn completed.".to_string(),
                model: Some("mock-model-v1".to_string()),
                new_handle: Some(json!({ "provider": "mock", "handle_id": "hdl_default" })),
                delay: Duration::ZERO,
            },
            calls: Arc::new(StdMutex::new(Vec::new())),
            steers: Arc::new(StdMutex::new(Vec::new())),
            active_controls: Arc::new(StdMutex::new(HashMap::new())),
            compact_script: Arc::new(StdMutex::new(VecDeque::new())),
            compact_calls: Arc::new(StdMutex::new(Vec::new())),
            evicted_sessions: Arc::new(StdMutex::new(Vec::new())),
        }
    }

    pub fn push_behavior(&self, behavior: MockTurnBehavior) {
        self.script
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(behavior);
    }

    pub fn push_compact_behavior(&self, behavior: MockCompactBehavior) {
        self.compact_script
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(behavior);
    }

    pub fn calls(&self) -> Vec<RecordedMockTurnCall> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn compact_calls(&self) -> Vec<RecordedMockCompactCall> {
        self.compact_calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn evicted_sessions(&self) -> Vec<(OrgId, ChatSessionId)> {
        self.evicted_sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn recorded_steers(&self) -> Vec<(ChatSessionId, ChatTurnId, String)> {
        self.steers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

#[async_trait]
impl HarnessProvider for MockHarnessProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        self.runtime_kind
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: self.runtime_kind,
            provider_id: format!("mock-{}", crate::db::runtime_kind_to_str(self.runtime_kind)),
            display_name: format!("Mock {:?}", self.runtime_kind),
            configured: true,
            models: self.models.clone(),
            capabilities: self.capabilities,
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        let recorded = RecordedMockTurnCall {
            session_id: req.session_id.clone(),
            turn_id: req.turn_id.clone(),
            turn_seq: req.turn_seq,
            prompt: req.prompt.clone(),
            effective_autonomy: req.effective_autonomy,
            working_directory: req.working_directory.clone(),
            existing_handle: req.existing_handle.clone(),
            has_mcp_bridge: req.mcp_bridge.is_some(),
            mcp_extra_env: req
                .mcp_bridge
                .as_ref()
                .map(|b| b.extra_env.clone())
                .unwrap_or_default(),
        };
        self.calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(recorded);

        let behavior = self
            .script
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front()
            .unwrap_or_else(|| self.default_behavior.clone());

        let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel();
        let key = (req.session_id.clone(), req.turn_id.clone());
        {
            let mut map = self
                .active_controls
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.insert(key.clone(), ctrl_tx);
        }
        let _active_guard = MapEntryGuard {
            map: Arc::clone(&self.active_controls),
            key,
        };

        match behavior {
            MockTurnBehavior::ExpireHandleOnce { reason } => {
                Err(ChatProviderError::HandleExpired { reason })
            }
            MockTurnBehavior::Fail { reason, retryable } => {
                let _ = event_tx
                    .send(ChatTurnEvent::TurnStarted {
                        runtime_kind: self.runtime_kind,
                        model: req.model.clone(),
                        resumed_session: req.existing_handle.is_some(),
                    })
                    .await;
                Err(ChatProviderError::Unavailable { reason, retryable })
            }
            MockTurnBehavior::Complete {
                events,
                final_text,
                model,
                new_handle,
                delay,
            } => {
                let _ = event_tx
                    .send(ChatTurnEvent::TurnStarted {
                        runtime_kind: self.runtime_kind,
                        model: model.clone().or(req.model.clone()),
                        resumed_session: req.existing_handle.is_some(),
                    })
                    .await;
                for ev in events {
                    let _ = event_tx.send(ev).await;
                }
                if !delay.is_zero() {
                    let sleep = tokio::time::sleep(delay);
                    tokio::pin!(sleep);
                    loop {
                        tokio::select! {
                            _ = &mut sleep => break,
                            Some(cmd) = ctrl_rx.recv() => {
                                if let MockControl::Interrupt(reason) = cmd {
                                    return Err(ChatProviderError::Interrupted {
                                        partial_text: Some(final_text),
                                        reason,
                                    });
                                }
                            }
                        }
                    }
                }
                let _ = event_tx
                    .send(ChatTurnEvent::DeltaText {
                        delta: final_text.clone(),
                    })
                    .await;
                Ok(ChatProviderTurnOutput {
                    new_handle,
                    final_text: Some(final_text),
                    model: model.or(req.model),
                    interrupted: false,
                })
            }
            MockTurnBehavior::WaitForControl {
                initial_events,
                partial_text,
                max_wait,
                new_handle,
            } => {
                let _ = event_tx
                    .send(ChatTurnEvent::TurnStarted {
                        runtime_kind: self.runtime_kind,
                        model: req.model.clone(),
                        resumed_session: req.existing_handle.is_some(),
                    })
                    .await;
                for ev in initial_events {
                    let _ = event_tx.send(ev).await;
                }
                let _ = event_tx
                    .send(ChatTurnEvent::DeltaText {
                        delta: partial_text.clone(),
                    })
                    .await;

                let mut assembled = partial_text;
                if max_wait.is_zero() {
                    Ok(ChatProviderTurnOutput {
                        new_handle,
                        final_text: Some(assembled),
                        model: Some("mock-model-v1".to_string()),
                        interrupted: false,
                    })
                } else {
                    match timeout(max_wait, ctrl_rx.recv()).await {
                        Ok(Some(MockControl::Steer(guidance))) => {
                            let addition = format!(" [steered: {guidance}]");
                            assembled.push_str(&addition);
                            let _ = event_tx
                                .send(ChatTurnEvent::DeltaText { delta: addition })
                                .await;
                            Ok(ChatProviderTurnOutput {
                                new_handle,
                                final_text: Some(assembled),
                                model: Some("mock-model-v1".to_string()),
                                interrupted: false,
                            })
                        }
                        Ok(Some(MockControl::Interrupt(reason))) => {
                            Err(ChatProviderError::Interrupted {
                                partial_text: Some(assembled),
                                reason,
                            })
                        }
                        Ok(None) | Err(_) => Ok(ChatProviderTurnOutput {
                            new_handle,
                            final_text: Some(assembled),
                            model: Some("mock-model-v1".to_string()),
                            interrupted: false,
                        }),
                    }
                }
            }
        }
    }

    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        if !self.capabilities.supports_steer {
            return Err(ChatProviderError::UnsupportedCapability(
                "mock provider does not support mid-turn steer",
            ));
        }
        let tx = {
            let map = self
                .active_controls
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.get(&(session_id.clone(), turn_id.clone())).cloned()
        };
        let Some(tx) = tx else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        self.steers.lock().unwrap_or_else(|e| e.into_inner()).push((
            session_id.clone(),
            turn_id.clone(),
            guidance.to_string(),
        ));
        tx.send(MockControl::Steer(guidance.to_string()))
            .map_err(|_| ChatProviderError::TurnNotRunning)
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        if !self.capabilities.supports_interrupt {
            return Err(ChatProviderError::UnsupportedCapability(
                "mock provider does not support interrupt",
            ));
        }
        let tx = {
            let map = self
                .active_controls
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.get(&(session_id.clone(), turn_id.clone())).cloned()
        };
        let Some(tx) = tx else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        tx.send(MockControl::Interrupt(reason.to_string()))
            .map_err(|_| ChatProviderError::TurnNotRunning)
    }

    async fn compact_session(
        &self,
        req: ChatSessionCompactRequest,
    ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
        self.compact_calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(RecordedMockCompactCall {
                org_id: req.org_id,
                session_id: req.session_id,
                existing_handle: req.existing_handle.clone(),
                working_directory: req.working_directory,
            });
        if !self.capabilities.supports_native_compact {
            return Err(ChatProviderError::UnsupportedCapability("compact_session"));
        }
        let behavior = self
            .compact_script
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front();
        match behavior {
            Some(MockCompactBehavior::Succeed(out)) => Ok(out),
            Some(MockCompactBehavior::Unsupported) => {
                Err(ChatProviderError::UnsupportedCapability("compact_session"))
            }
            Some(MockCompactBehavior::HandleExpired { reason }) => {
                Err(ChatProviderError::HandleExpired { reason })
            }
            Some(MockCompactBehavior::Unavailable { reason, retryable }) => {
                Err(ChatProviderError::Unavailable { reason, retryable })
            }
            Some(MockCompactBehavior::Unconfigured) => Err(ChatProviderError::Unconfigured),
            None => Ok(ChatSessionCompactOutput {
                updated_handle: Some(req.existing_handle),
                used_tokens: None,
                max_tokens: None,
            }),
        }
    }

    async fn evict_session(&self, org_id: &OrgId, session_id: &ChatSessionId) {
        self.evicted_sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((org_id.clone(), session_id.clone()));
    }
}

#[cfg(test)]
mod tests;
