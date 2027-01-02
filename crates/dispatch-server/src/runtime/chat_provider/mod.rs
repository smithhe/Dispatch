//! Capability-declaring multi-harness chat provider abstraction and first-class runtime
//! implementations (`Codex`, `CursorCloud`, `Antigravity`, plus deterministic `MockHarnessProvider`).
//!
//! Designed so additional chat harnesses (e.g. Claude Code, OpenCode, etc.) can be added as
//! standalone adapter modules implementing [`HarnessProvider`] without modifying turn orchestration.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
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
    DecisionCardId, OrgId, ProductId, ProjectId, RoomId, RuntimeKind, TicketId,
};
use dispatch_kernels::domain::policy_scope as kernel_policy;
use dispatch_kernels::runtime::acp_policy::{
    self as kernel_acp, AcpAutoAllowReason, AcpAvailableSessionModes, AcpDeclineReason,
    AcpPermissionDecision, AcpSessionMode, AcpToolKindClass, ApprovalDecision, AutonomyMode,
    LeaseActive, OperationFacts, OsSandboxMode, PermissionGrantPolicy,
    PermissionOptionAvailability, PermissionOptionSelection,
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

use crate::storage::Redactor;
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

fn build_harness_prompt(req: &ChatProviderTurnRequest) -> String {
    let mut prompt = String::new();
    prompt.push_str(&format!(
        "Agent: {} ({}) | Role: {} | Effective Autonomy: {}\n",
        req.agent_name,
        req.agent_id,
        req.agent_role,
        req.effective_autonomy.as_str()
    ));
    if let Some(ref repo) = req.repository {
        prompt.push_str(&format!("Repository: {repo}\n"));
    }
    if let Some(ref cwd) = req.working_directory {
        prompt.push_str(&format!("Working Directory: {cwd}\n"));
    }
    if !req.workspace_context.trim().is_empty() {
        prompt.push_str("\nWorkspace Context:\n");
        prompt.push_str(req.workspace_context.trim());
        prompt.push('\n');
    }
    if !req.history.is_empty() {
        prompt.push_str("\nRecent History:\n");
        for (role, text) in &req.history {
            prompt.push_str(&format!("{role}: {}\n", text.trim()));
        }
    }
    prompt.push_str("\nOwner Message:\n");
    prompt.push_str(req.prompt.trim());
    prompt
}

/// Redacts explicit provider secrets and heuristic credential patterns (`Redactor`), and strips
/// NUL (`\0`) bytes before emitting streamed text or persisting errors.
pub(crate) fn sanitize_provider_text(text: &str, secrets: &[&str]) -> String {
    let first = redact_secrets(text, secrets);
    let second =
        String::from_utf8_lossy(&Redactor::new().redact_str(&first).redacted_bytes).into_owned();
    second.replace('\0', "")
}

const fn action_type_to_kernel(action: ActionType) -> kernel_policy::ActionType {
    match action {
        ActionType::ReadRepo => kernel_policy::ActionType::ReadRepo,
        ActionType::CreateBranch => kernel_policy::ActionType::CreateBranch,
        ActionType::PushCode => kernel_policy::ActionType::PushCode,
        ActionType::OpenPullRequest => kernel_policy::ActionType::OpenPullRequest,
        ActionType::CommentPullRequest => kernel_policy::ActionType::CommentPullRequest,
        ActionType::MergePullRequest => kernel_policy::ActionType::MergePullRequest,
        ActionType::RunTests => kernel_policy::ActionType::RunTests,
        ActionType::DeployStaging => kernel_policy::ActionType::DeployStaging,
        ActionType::DeployProduction => kernel_policy::ActionType::DeployProduction,
        ActionType::ModifyInfrastructure => kernel_policy::ActionType::ModifyInfrastructure,
        ActionType::ManageTickets => kernel_policy::ActionType::ManageTickets,
    }
}

const fn autonomy_to_kernel(mode: ChatAutonomyMode) -> AutonomyMode {
    match mode {
        ChatAutonomyMode::PlanReadOnly => AutonomyMode::PlanReadOnly,
        ChatAutonomyMode::ApprovalRequired => AutonomyMode::ApprovalRequired,
        ChatAutonomyMode::AutoEdit => AutonomyMode::AutoEdit,
        ChatAutonomyMode::AutoApprove => AutonomyMode::AutoApprove,
        ChatAutonomyMode::FullAccess => AutonomyMode::FullAccess,
    }
}

const fn os_sandbox_from_kernel(mode: OsSandboxMode) -> AcpOsSandboxMode {
    match mode {
        OsSandboxMode::Disabled => AcpOsSandboxMode::Disabled,
        OsSandboxMode::WorkspaceWrite => AcpOsSandboxMode::WorkspaceWrite,
    }
}

fn classify_acp_tool_kind_class(method_or_kind: &str) -> AcpToolKindClass {
    let lower = method_or_kind.trim().to_ascii_lowercase();
    if matches!(lower.as_str(), "read" | "search") {
        return AcpToolKindClass::ReadOrSearch;
    }
    if lower.contains("filechange")
        || matches!(
            lower.as_str(),
            "edit" | "write" | "patch" | "delete" | "move"
        )
    {
        return AcpToolKindClass::LocalFileEdit;
    }
    AcpToolKindClass::CommandOrOther
}

/// Returns `true` when an [`ActionType`] is high-impact or targets a deployment/infrastructure
/// environment and therefore MUST always require owner approval even under `AutoEdit`.
const fn is_privileged_or_deploy_action(action: ActionType) -> bool {
    kernel_acp::is_privileged_or_deploy_action(action_type_to_kernel(action))
}

/// Returns `true` when `word` appears in lowercase `haystack_lower` bounded on both sides by
/// non-ASCII-alphanumeric/non-underscore characters (or start/end of string).
fn contains_ascii_word(haystack_lower: &str, word: &str) -> bool {
    if word.is_empty() {
        return false;
    }
    let bytes = haystack_lower.as_bytes();
    let word_len = word.len();
    let mut start = 0;
    while let Some(rel) = haystack_lower[start..].find(word) {
        let idx = start + rel;
        let before_ok =
            idx == 0 || !(bytes[idx - 1].is_ascii_alphanumeric() || bytes[idx - 1] == b'_');
        let after = idx + word_len;
        let after_ok =
            after == bytes.len() || !(bytes[after].is_ascii_alphanumeric() || bytes[after] == b'_');
        if before_ok && after_ok {
            return true;
        }
        start = idx + 1;
    }
    false
}

/// Classifies a provider approval request (from method name, tool kind, and summary/command text)
/// into a canonical [`ActionType`] while failing safe on privileged/deploy/infrastructure keywords.
fn classify_approval_action(method_or_kind: &str, summary: &str) -> ActionType {
    let combined = format!("{method_or_kind} {summary}").to_ascii_lowercase();
    if combined.contains("terraform")
        || contains_ascii_word(&combined, "tofu")
        || combined.contains("opentofu")
        || combined.contains("pulumi")
        || combined.contains("ansible")
        || combined.contains("cloudformation")
        || combined.contains("kubectl")
        || contains_ascii_word(&combined, "helm")
        || combined.contains("modify_infrastructure")
        || combined.contains("modify infrastructure")
        || combined.contains("infrastructure")
    {
        return ActionType::ModifyInfrastructure;
    }
    if combined.contains("deploy") && (combined.contains("prod") || combined.contains("production"))
    {
        return ActionType::DeployProduction;
    }
    if combined.contains("deploy") {
        return ActionType::DeployStaging;
    }
    if combined.contains("pr merge")
        || combined.contains("merge_pull_request")
        || combined.contains("merge pull request")
        || combined.contains("merge pr")
    {
        return ActionType::MergePullRequest;
    }
    let lower_kind = method_or_kind.to_ascii_lowercase();
    if lower_kind.contains("filechange")
        || lower_kind.contains("patch")
        || lower_kind.contains("edit")
        || lower_kind.contains("write")
        || lower_kind.contains("delete")
        || lower_kind.contains("move")
        || combined.contains("git push")
        || combined.contains("push_code")
    {
        return ActionType::PushCode;
    }
    if lower_kind == "read" || lower_kind == "search" {
        return ActionType::ReadRepo;
    }
    ActionType::RunTests
}

/// Returns `true` when an operation may be auto-approved under [`ChatAutonomyMode::AutoEdit`].
///
/// Strictly permits ONLY local workspace read/search/file-edit operations (and never privileged,
/// deploy, or infrastructure actions). Arbitrary shell/command execution (`commandExecution`,
/// `execute`, `terminal`, or unknown kinds) ALWAYS routes to human approval.
fn should_auto_approve_in_auto_edit(
    method_or_kind: &str,
    action: ActionType,
    has_working_dir: bool,
) -> bool {
    kernel_acp::should_auto_approve_tool_in_auto_edit(
        classify_acp_tool_kind_class(method_or_kind),
        action_type_to_kernel(action),
        has_working_dir,
    )
}

/// Extracts a string command representation from either a JSON string, an array of args/values,
/// or a command object.
fn extract_command_value(val: &Value) -> Option<String> {
    if let Some(s) = val.as_str() {
        let trimmed = s.trim();
        return (!trimmed.is_empty()).then(|| trimmed.to_string());
    }
    if let Some(arr) = val.as_array() {
        let non_null: Vec<&Value> = arr.iter().filter(|item| !item.is_null()).collect();
        if non_null.is_empty() {
            return None;
        }
        if non_null.iter().all(|item| item.is_string()) {
            let parts: Vec<String> = non_null
                .into_iter()
                .filter_map(|item| {
                    let t = item.as_str()?.trim();
                    (!t.is_empty()).then(|| t.to_string())
                })
                .collect();
            return (!parts.is_empty()).then(|| parts.join(" "));
        }
        let parts: Vec<String> = non_null
            .into_iter()
            .filter_map(extract_command_value)
            .collect();
        return (!parts.is_empty()).then(|| parts.join(" ; "));
    }
    if let Some(obj) = val.as_object() {
        let mut obj_cmds = Vec::new();
        for key in ["command", "cmd", "CommandLine", "parsedCmd", "argv"] {
            if let Some(extracted) = obj.get(key).and_then(extract_command_value)
                && !obj_cmds.contains(&extracted)
            {
                obj_cmds.push(extracted);
            }
        }
        if !obj_cmds.is_empty() {
            return Some(obj_cmds.join(" ; "));
        }
        let serialized = val.to_string();
        if serialized != "{}" {
            return Some(serialized);
        }
    }
    None
}

/// Collects every `Value::Object` from `val`, recursively flattening `Value::Array` elements
/// (such as merged arrays produced by trimmed-key collisions).
fn collect_object_values<'a>(val: Option<&'a Value>, out: &mut Vec<&'a Value>) {
    match val {
        Some(v @ Value::Object(_)) => out.push(v),
        Some(Value::Array(arr)) => {
            for item in arr {
                collect_object_values(Some(item), out);
            }
        }
        _ => {}
    }
}

/// Collects deduplicated non-empty trimmed strings from `Value::String` or recursively flattened
/// `Value::Array` values.
fn collect_non_empty_strings(val: Option<&Value>, out: &mut Vec<String>) {
    match val {
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if !trimmed.is_empty() && !out.iter().any(|existing| existing == trimmed) {
                out.push(trimmed.to_string());
            }
        }
        Some(Value::Array(arr)) => {
            for item in arr {
                collect_non_empty_strings(Some(item), out);
            }
        }
        _ => {}
    }
}

/// Unambiguous file-path JSON keys checked across file-change / permission payloads.
const DIRECT_CHANGE_PATH_FIELDS: &[&str] = &[
    "path",
    "file",
    "filePath",
    "file_path",
    "filename",
    "oldPath",
    "newPath",
    "old_path",
    "new_path",
    "move_path",
    "movePath",
    "targetPath",
    "targetFile",
    "target_file",
];

/// Generic source/destination keys checked ONLY for explicit `move` operations so text-replacement
/// payloads like `{ "from": "old text", "to": "new text" }` are never mistaken for file paths.
const MOVE_OPERATION_PATH_FIELDS: &[&str] = &["from", "to", "source", "destination"];

/// Returns `true` if `val` contains any JSON object key at any depth with leading or trailing
/// whitespace (`k != k.trim()`).
fn contains_whitespace_padded_key(val: &Value) -> bool {
    match val {
        Value::Object(map) => map
            .iter()
            .any(|(k, v)| k != k.trim() || contains_whitespace_padded_key(v)),
        Value::Array(arr) => arr.iter().any(contains_whitespace_padded_key),
        _ => false,
    }
}

/// Recursively clones `val`, trimming every object key (`k.trim()`). When two keys in the same
/// object collide after trimming (e.g., `"path"` + `" path "`, `"kind"` + `" kind "`, `"cwd"` +
/// `" cwd "`), merges their values into a flattened `Value::Array` so no value is ever lost.
fn trim_json_keys_merging_collisions(val: &Value) -> Value {
    match val {
        Value::Array(arr) => {
            Value::Array(arr.iter().map(trim_json_keys_merging_collisions).collect())
        }
        Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                let key = k.trim().to_string();
                let trimmed_v = trim_json_keys_merging_collisions(v);
                match out.remove(&key) {
                    None => {
                        out.insert(key, trimmed_v);
                    }
                    Some(existing) => {
                        let mut merged = match existing {
                            Value::Array(items) => items,
                            other => vec![other],
                        };
                        match trimmed_v {
                            Value::Array(items) => merged.extend(items),
                            other => merged.push(other),
                        }
                        out.insert(key, Value::Array(merged));
                    }
                }
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

fn value_is_move_or_rename_str(val: &Value) -> bool {
    match val {
        Value::String(s) => matches!(s.trim().to_ascii_lowercase().as_str(), "move" | "rename"),
        Value::Array(arr) => arr.iter().any(value_is_move_or_rename_str),
        _ => false,
    }
}

fn map_type_or_action_is_move(map: &serde_json::Map<String, Value>) -> bool {
    ["type", "action"]
        .into_iter()
        .any(|k| map.get(k).is_some_and(value_is_move_or_rename_str))
}

fn is_move_or_rename_kind(val: &Value) -> bool {
    match val {
        Value::String(s) => matches!(s.trim().to_ascii_lowercase().as_str(), "move" | "rename"),
        Value::Object(map) => {
            map_type_or_action_is_move(map)
                || map.get("move_path").is_some_and(|v| !v.is_null())
                || map.get("movePath").is_some_and(|v| !v.is_null())
        }
        Value::Array(arr) => arr.iter().any(is_move_or_rename_kind),
        _ => false,
    }
}

fn map_indicates_move(map: &serde_json::Map<String, Value>, inherited_move: bool) -> bool {
    inherited_move
        || map.get("kind").is_some_and(is_move_or_rename_kind)
        || map_type_or_action_is_move(map)
}

fn push_optional_cwd_field(
    map: &serde_json::Map<String, Value>,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
    move_ctx: bool,
) -> Result<(), ()> {
    let Some(cwd_val) = map.get("cwd") else {
        return Ok(());
    };
    if cwd_val.is_null() {
        return Ok(());
    }
    match cwd_val {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Err(());
            }
            cwds.push(trimmed.to_string());
            Ok(())
        }
        Value::Array(arr) => {
            for elem in arr {
                match elem {
                    Value::String(s) => {
                        let trimmed = s.trim();
                        if !trimmed.is_empty() {
                            cwds.push(trimmed.to_string());
                        }
                    }
                    Value::Object(_) | Value::Array(_) => {
                        let _ = collect_target_paths_from_changes(elem, out, cwds, true, move_ctx);
                    }
                    _ => {}
                }
            }
            Err(())
        }
        Value::Object(_) => {
            let _ = collect_target_paths_from_changes(cwd_val, out, cwds, true, move_ctx);
            Err(())
        }
        _ => Err(()),
    }
}

/// Inspects direct (and optional move-operation) path fields on `map`, pushing every valid
/// non-empty string path into `out` and recursively harvesting non-string object/array values
/// while flagging `had_error = true`. Returns `(found_valid, had_error)`.
fn push_string_path_fields(
    map: &serde_json::Map<String, Value>,
    include_move_fields: bool,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> (bool, bool) {
    let mut found_valid = false;
    let mut had_error = false;
    let fields = DIRECT_CHANGE_PATH_FIELDS.iter().copied().chain(
        include_move_fields
            .then_some(MOVE_OPERATION_PATH_FIELDS)
            .into_iter()
            .flatten()
            .copied(),
    );
    for field in fields {
        if let Some(v) = map.get(field)
            && !v.is_null()
        {
            match v {
                Value::String(s) => {
                    let trimmed = s.trim();
                    if trimmed.is_empty() {
                        had_error = true;
                    } else {
                        out.push(trimmed.to_string());
                        found_valid = true;
                    }
                }
                Value::Array(arr) => {
                    had_error = true;
                    for elem in arr {
                        let _ = collect_target_paths_from_changes(
                            elem,
                            out,
                            cwds,
                            true,
                            include_move_fields,
                        );
                    }
                }
                Value::Object(_) => {
                    had_error = true;
                    let _ =
                        collect_target_paths_from_changes(v, out, cwds, true, include_move_fields);
                }
                _ => {
                    had_error = true;
                }
            }
        }
    }
    (found_valid, had_error)
}

fn map_has_array_type_or_action(map: &serde_json::Map<String, Value>) -> bool {
    ["type", "action"]
        .into_iter()
        .any(|k| map.get(k).is_some_and(Value::is_array))
}

fn inspect_kind_value(
    kind_val: &Value,
    move_ctx: bool,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> (bool, bool) {
    match kind_val {
        Value::Object(kind_map) => {
            let kind_move_ctx = map_indicates_move(kind_map, move_ctx);
            let mut had_error = map_has_array_type_or_action(kind_map);
            if push_optional_cwd_field(kind_map, out, cwds, kind_move_ctx).is_err() {
                had_error = true;
            }
            let (mut found_kind, kind_err) =
                push_string_path_fields(kind_map, kind_move_ctx, out, cwds);
            had_error |= kind_err;
            for batch_field in ["files", "paths"] {
                if let Some(batch_val) = kind_map.get(batch_field)
                    && !batch_val.is_null()
                {
                    let before = out.len();
                    if batch_val.is_object() {
                        had_error = true;
                        let _ = collect_target_paths_from_changes(
                            batch_val,
                            out,
                            cwds,
                            true,
                            kind_move_ctx,
                        );
                    } else if collect_target_paths_from_changes(
                        batch_val,
                        out,
                        cwds,
                        false,
                        kind_move_ctx,
                    )
                    .is_err()
                    {
                        had_error = true;
                    }
                    if out.len() > before {
                        found_kind = true;
                    }
                }
            }
            (found_kind, had_error)
        }
        Value::Array(arr) => {
            let mut found = false;
            let mut had_error = true;
            for item in arr {
                let (f, e) = inspect_kind_value(item, move_ctx, out, cwds);
                found |= f;
                had_error |= e;
            }
            (found, had_error)
        }
        _ => (false, false),
    }
}

fn extract_direct_change_fields(
    map: &serde_json::Map<String, Value>,
    include_summary: bool,
    include_move_fields: bool,
) -> Vec<String> {
    let move_ctx = map_indicates_move(map, include_move_fields);
    let mut parts = Vec::new();
    let fields: Vec<&str> = DIRECT_CHANGE_PATH_FIELDS
        .iter()
        .copied()
        .chain(
            move_ctx
                .then_some(MOVE_OPERATION_PATH_FIELDS)
                .into_iter()
                .flatten()
                .copied(),
        )
        .collect();
    for field in &fields {
        collect_non_empty_strings(map.get(*field), &mut parts);
    }
    // Codex v2 `FileUpdateChange` nests `move_path` inside `kind` (e.g.
    // `{ "path": "src/lib.rs", "kind": { "type": "update", "move_path": "..." } }`).
    let mut kind_objs = Vec::new();
    collect_object_values(map.get("kind"), &mut kind_objs);
    for kind_obj in kind_objs {
        if let Some(kind_map) = kind_obj.as_object() {
            let kind_move_ctx = map_indicates_move(kind_map, move_ctx);
            for field in DIRECT_CHANGE_PATH_FIELDS.iter().copied().chain(
                kind_move_ctx
                    .then_some(MOVE_OPERATION_PATH_FIELDS)
                    .into_iter()
                    .flatten()
                    .copied(),
            ) {
                collect_non_empty_strings(kind_map.get(field), &mut parts);
            }
        }
    }
    if include_summary {
        collect_non_empty_strings(map.get("summary"), &mut parts);
    }
    parts
}

#[cfg(test)]
fn extract_changes_value(val: &Value) -> Option<String> {
    extract_changes_value_with_move(val, false)
}

/// Extracts a compact summary of file-change paths/descriptions from Codex `params.changes`,
/// handling strings, arrays, single-change objects (`{ "path": "...", "diff": "..." }`),
/// sibling `files`/`paths` arrays, and path-keyed maps (`{ "src/a.rs": { "kind": "update", "move_path": "..." } }`).
fn extract_changes_value_with_move(val: &Value, include_move_fields: bool) -> Option<String> {
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        }
        Value::Array(arr) => {
            let parts: Vec<String> = arr
                .iter()
                .filter_map(|item| extract_changes_value_with_move(item, include_move_fields))
                .collect();
            (!parts.is_empty()).then(|| parts.join(", "))
        }
        Value::Object(map) => {
            let move_ctx = map_indicates_move(map, include_move_fields);
            let mut direct_parts = extract_direct_change_fields(map, true, move_ctx);
            for batch_field in ["files", "paths"] {
                if let Some(batch_val) = map.get(batch_field)
                    && !batch_val.is_null()
                    && let Some(nested) = extract_changes_value_with_move(batch_val, move_ctx)
                {
                    direct_parts.push(nested);
                }
            }
            if !direct_parts.is_empty() {
                return Some(direct_parts.join(", "));
            }
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by_key(|(a, _)| *a);
            let mut parts: Vec<String> = Vec::new();
            for (k, v) in entries {
                let key_trimmed = k.trim();
                if !key_trimmed.is_empty() {
                    parts.push(key_trimmed.to_string());
                }
                match v {
                    Value::Object(nested_map) => {
                        for nested in extract_direct_change_fields(
                            nested_map,
                            true,
                            map_indicates_move(nested_map, move_ctx),
                        ) {
                            if nested != key_trimmed {
                                parts.push(nested);
                            }
                        }
                    }
                    Value::Array(arr) => {
                        for item in arr {
                            if let Some(nested) = extract_changes_value_with_move(item, move_ctx)
                                && nested != key_trimmed
                            {
                                parts.push(nested);
                            }
                        }
                    }
                    _ => {}
                }
            }
            (!parts.is_empty()).then(|| parts.join(", "))
        }
        _ => None,
    }
}

/// Lexically normalizes an absolute path without requiring filesystem existence, returning `None`
/// if `..` traversal attempts to escape above the root or if the path is not absolute.
fn normalize_absolute_lexical_path(path: &Path) -> Option<PathBuf> {
    use std::path::Component;
    let mut normalized = PathBuf::new();
    let mut saw_root = false;
    let mut depth: usize = 0;
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => normalized.push(p.as_os_str()),
            Component::RootDir => {
                normalized.push(comp.as_os_str());
                saw_root = true;
            }
            Component::CurDir => {}
            Component::ParentDir => {
                if depth == 0 {
                    return None;
                }
                normalized.pop();
                depth -= 1;
            }
            Component::Normal(seg) => {
                normalized.push(seg);
                depth += 1;
            }
        }
    }
    saw_root.then_some(normalized)
}

/// Returns `true` when `raw_path` resolves strictly within `workspace_root` (rejecting empty/NUL
/// paths, ANY `..` parent-directory traversal component, absolute paths outside `workspace_root`,
/// and live or dangling symlink escapes when `workspace_root` exists on disk).
fn is_path_strictly_within_workspace(raw_path: &str, workspace_root: &Path) -> bool {
    use std::path::Component;
    let trimmed = raw_path.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return false;
    }
    let Some(norm_root) = normalize_absolute_lexical_path(workspace_root) else {
        return false;
    };
    let candidate = Path::new(trimmed);
    // Reject ANY `..` component to prevent lexical-vs-POSIX divergence across symlinks
    // (e.g., `symlink_to_outside/../target`); those always route to human approval.
    if candidate
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return false;
    }
    let joined = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        norm_root.join(candidate)
    };
    let Some(norm_target) = normalize_absolute_lexical_path(&joined) else {
        return false;
    };
    if !norm_target.starts_with(&norm_root) {
        return false;
    }
    // When `workspace_root` exists on disk, guard against both live AND dangling symlink escapes
    // on the target or its nearest existing ancestor using `symlink_metadata`.
    if let Ok(canon_root) = std::fs::canonicalize(&norm_root) {
        let mut probe = norm_target.as_path();
        loop {
            match std::fs::symlink_metadata(probe) {
                Ok(_) => {
                    let Ok(canon_probe) = std::fs::canonicalize(probe) else {
                        return false;
                    };
                    if !canon_probe.starts_with(&canon_root) {
                        return false;
                    }
                    break;
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    let Some(parent) = probe.parent() else {
                        return false;
                    };
                    probe = parent;
                }
                Err(_) => return false,
            }
        }
    }
    true
}

/// Resolves a validated `cwd` value against `workspace_root`, returning `None` if it is not
/// strictly confined within `workspace_root`.
fn resolve_confined_cwd(raw_cwd: &str, workspace_root: &Path) -> Option<PathBuf> {
    if !is_path_strictly_within_workspace(raw_cwd, workspace_root) {
        return None;
    }
    let norm_root = normalize_absolute_lexical_path(workspace_root)?;
    let p = Path::new(raw_cwd.trim());
    let joined = if p.is_absolute() {
        p.to_path_buf()
    } else {
        norm_root.join(p)
    };
    normalize_absolute_lexical_path(&joined)
}

/// Returns `true` when `path` contains a `.git` path component (case-insensitive) — covering
/// `.git` itself (including worktree gitfiles), `.git/hooks/*`, `.git/config`,
/// `.git/config.worktree`, nested submodule/worktree control files
/// (`.git/modules/<name>/hooks/*`, `.git/worktrees/<name>/config.worktree`), and any other
/// Git internal metadata that must never be auto-approved for writes or used as a command `cwd`.
fn is_protected_git_control_path(path: &Path) -> bool {
    path.components().any(|c| match c {
        std::path::Component::Normal(seg) => seg.to_string_lossy().eq_ignore_ascii_case(".git"),
        _ => false,
    })
}

/// Returns `true` when `raw_path` (lexically or via any symlink ancestor within `workspace_root`)
/// resolves to a protected Git control path (any path containing a `.git` component), failing
/// closed on canonicalization errors when `workspace_root` exists on disk.
fn is_path_protected_git_control_target(raw_path: &str, workspace_root: &Path) -> bool {
    let trimmed = raw_path.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return true;
    }
    let Some(norm_root) = normalize_absolute_lexical_path(workspace_root) else {
        return true;
    };
    let candidate = Path::new(trimmed);
    let joined = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        norm_root.join(candidate)
    };
    let Some(norm_target) = normalize_absolute_lexical_path(&joined) else {
        return true;
    };
    if is_protected_git_control_path(&norm_target) {
        return true;
    }
    match std::fs::canonicalize(&norm_root) {
        Ok(_) => {
            let mut probe = norm_target.as_path();
            let mut missing_tail: Vec<std::ffi::OsString> = Vec::new();
            loop {
                match std::fs::symlink_metadata(probe) {
                    Ok(_) => {
                        let Ok(mut canon_probe) = std::fs::canonicalize(probe) else {
                            return true;
                        };
                        if is_protected_git_control_path(&canon_probe) {
                            return true;
                        }
                        for seg in missing_tail.into_iter().rev() {
                            canon_probe.push(seg);
                        }
                        if is_protected_git_control_path(&canon_probe) {
                            return true;
                        }
                        break;
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        let Some(name) = probe.file_name() else {
                            return true;
                        };
                        missing_tail.push(name.to_os_string());
                        let Some(parent) = probe.parent() else {
                            return true;
                        };
                        probe = parent;
                    }
                    Err(_) => return true,
                }
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return true,
    }
    false
}

/// Verifies every path in `paths` stays strictly confined to `workspace_root`, ALSO resolving
/// relative target paths against every validated `cwd` in `resolved_cwds` so subdirectory `cwd`
/// and relative symlink escapes are caught, and rejecting writes targeting `.git/hooks` or
/// `.git/config`.
fn all_paths_confined_under_workspace_and_cwds(
    paths: &[String],
    ws: &Path,
    resolved_cwds: &[PathBuf],
) -> bool {
    if paths.is_empty() {
        return false;
    }
    for raw in paths {
        if !is_path_strictly_within_workspace(raw, ws)
            || is_path_protected_git_control_target(raw, ws)
        {
            return false;
        }
        let trimmed = raw.trim();
        if !Path::new(trimmed).is_absolute() {
            for cwd in resolved_cwds {
                let joined = cwd.join(trimmed);
                let Some(joined_str) = joined.to_str() else {
                    return false;
                };
                if !is_path_strictly_within_workspace(joined_str, ws)
                    || is_path_protected_git_control_target(joined_str, ws)
                {
                    return false;
                }
            }
        }
    }
    true
}

fn verify_paths_and_cwds_confined(paths: &[String], raw_cwds: &[String], ws: &Path) -> bool {
    let mut resolved_cwds = Vec::with_capacity(raw_cwds.len());
    for raw_cwd in raw_cwds {
        let Some(resolved) = resolve_confined_cwd(raw_cwd, ws) else {
            return false;
        };
        if is_path_protected_git_control_target(raw_cwd, ws)
            || is_protected_git_control_path(&resolved)
            || resolved
                .to_str()
                .is_none_or(|s| is_path_protected_git_control_target(s, ws))
        {
            return false;
        }
        resolved_cwds.push(resolved);
    }
    all_paths_confined_under_workspace_and_cwds(paths, ws, &resolved_cwds)
}

fn is_change_schema_key(key: &str, move_ctx: bool) -> bool {
    matches!(key, "kind" | "files" | "paths" | "cwd")
        || DIRECT_CHANGE_PATH_FIELDS.contains(&key)
        || (move_ctx && MOVE_OPERATION_PATH_FIELDS.contains(&key))
}

fn inspect_path_keyed_object_body(
    val_map: &serde_json::Map<String, Value>,
    move_ctx: bool,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> bool {
    let mut had_error = map_has_array_type_or_action(val_map);
    let entry_move_ctx = map_indicates_move(val_map, move_ctx);
    if push_optional_cwd_field(val_map, out, cwds, entry_move_ctx).is_err() {
        had_error = true;
    }
    let (_, entry_err) = push_string_path_fields(val_map, entry_move_ctx, out, cwds);
    had_error |= entry_err;
    if let Some(kind_val) = val_map.get("kind") {
        let (_, kind_err) = inspect_kind_value(kind_val, entry_move_ctx, out, cwds);
        had_error |= kind_err;
    }
    for batch_field in ["files", "paths"] {
        if let Some(batch_val) = val_map.get(batch_field)
            && !batch_val.is_null()
        {
            if batch_val.is_object() {
                had_error = true;
                let _ =
                    collect_target_paths_from_changes(batch_val, out, cwds, true, entry_move_ctx);
            } else if collect_target_paths_from_changes(batch_val, out, cwds, false, entry_move_ctx)
                .is_err()
            {
                had_error = true;
            }
        }
    }
    had_error
}

fn harvest_path_keyed_entry(
    key: &str,
    val_map: &serde_json::Map<String, Value>,
    move_ctx: bool,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> bool {
    let mut had_error = false;
    let trimmed = key.trim();
    if trimmed.is_empty() {
        had_error = true;
    } else {
        out.push(trimmed.to_string());
    }
    had_error |= inspect_path_keyed_object_body(val_map, move_ctx, out, cwds);
    had_error
}

fn harvest_path_keyed_value(
    key: &str,
    val: &Value,
    move_ctx: bool,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> bool {
    match val {
        Value::Object(val_map) => harvest_path_keyed_entry(key, val_map, move_ctx, out, cwds),
        Value::Array(arr) => {
            let trimmed = key.trim();
            if !trimmed.is_empty() {
                out.push(trimmed.to_string());
            }
            for item in arr {
                match item {
                    Value::Object(val_map) => {
                        let _ = inspect_path_keyed_object_body(val_map, move_ctx, out, cwds);
                    }
                    Value::Array(_) => {
                        let _ = harvest_path_keyed_value("", item, move_ctx, out, cwds);
                    }
                    Value::String(s) => {
                        let s = s.trim();
                        if !s.is_empty() {
                            out.push(s.to_string());
                        }
                    }
                    _ => {}
                }
            }
            true
        }
        _ => true,
    }
}

/// Extracts all file paths and per-entry `cwd` values referenced by a Codex/ACP `changes` or
/// `locations` JSON value (`String`, `Array`, single-change `Object`, or top-level path-keyed
/// `Object` map). Returns `Err(())` when a non-empty structure is present whose paths or `cwd`
/// cannot be verified, while still harvesting every valid path/cwd for classification parity.
fn collect_target_paths_from_changes(
    val: &Value,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
    allow_path_keyed_map: bool,
    include_move_fields: bool,
) -> Result<(), ()> {
    match val {
        Value::Null => Ok(()),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Err(());
            }
            out.push(trimmed.to_string());
            Ok(())
        }
        Value::Array(arr) => {
            if arr.is_empty() {
                return Ok(());
            }
            let mut had_error = false;
            for item in arr {
                let before = out.len();
                if collect_target_paths_from_changes(item, out, cwds, false, include_move_fields)
                    .is_err()
                    || out.len() == before
                {
                    had_error = true;
                }
            }
            if had_error { Err(()) } else { Ok(()) }
        }
        Value::Object(map) => {
            if map.is_empty() {
                return Ok(());
            }
            let move_ctx = map_indicates_move(map, include_move_fields);
            let mut had_error = map_has_array_type_or_action(map);
            if push_optional_cwd_field(map, out, cwds, move_ctx).is_err() {
                had_error = true;
            }
            let saw_schema_key = map.keys().any(|k| is_change_schema_key(k, move_ctx));
            let (found_direct, direct_err) = push_string_path_fields(map, move_ctx, out, cwds);
            let mut found_known = found_direct;
            had_error |= direct_err;
            // Inspect nested `kind` objects (Codex v2 `FileUpdateChange` embeds `move_path` under `kind`).
            if let Some(kind_val) = map.get("kind") {
                let (found_kind, kind_err) = inspect_kind_value(kind_val, move_ctx, out, cwds);
                found_known |= found_kind;
                had_error |= kind_err;
            }
            // Check BOTH `files` AND `paths` without short-circuiting on `found_known` or `.or_else()`.
            for batch_field in ["files", "paths"] {
                if let Some(batch_val) = map.get(batch_field)
                    && !batch_val.is_null()
                {
                    let before = out.len();
                    if batch_val.is_object() {
                        had_error = true;
                        let _ =
                            collect_target_paths_from_changes(batch_val, out, cwds, true, move_ctx);
                    } else if collect_target_paths_from_changes(
                        batch_val, out, cwds, false, move_ctx,
                    )
                    .is_err()
                    {
                        had_error = true;
                    }
                    if out.len() > before {
                        found_known = true;
                    }
                }
            }
            if !allow_path_keyed_map {
                if saw_schema_key {
                    for (k, v) in map {
                        if is_change_schema_key(k, move_ctx) {
                            continue;
                        }
                        if matches!(v, Value::Object(_) | Value::Array(_)) {
                            had_error = true;
                            let _ = harvest_path_keyed_value(k, v, move_ctx, out, cwds);
                        }
                    }
                    return if had_error || !found_known {
                        Err(())
                    } else {
                        Ok(())
                    };
                }
                for (k, v) in map {
                    if matches!(v, Value::Object(_) | Value::Array(_)) {
                        let _ = harvest_path_keyed_value(k, v, move_ctx, out, cwds);
                    }
                }
                return Err(());
            }
            if saw_schema_key {
                // Schema-keyed objects with no valid target paths (e.g. `{ "files": {} }`,
                // `{ "paths": {} }`, `{ "kind": { "type": "update" } }`) always fail closed,
                // independent of key order.
                if !found_known {
                    had_error = true;
                }
                // Mixed-shape objects carrying path-keyed object/array siblings alongside schema
                // keys always fail confinement closed while harvesting every sibling path/cwd.
                for (k, v) in map {
                    if is_change_schema_key(k, move_ctx) {
                        continue;
                    }
                    if matches!(v, Value::Object(_) | Value::Array(_)) {
                        had_error = true;
                        let _ = harvest_path_keyed_value(k, v, move_ctx, out, cwds);
                    }
                }
                return if had_error { Err(()) } else { Ok(()) };
            }
            // Pure top-level path-keyed map shape: `{ "src/lib.rs": { "kind": "update", "move_path": "..." } }`.
            // Require every map value to be an object so an unrecognized single-change object with
            // string fields cannot fall through to treating JSON field names as relative paths.
            for (k, v) in map {
                if harvest_path_keyed_value(k, v, move_ctx, out, cwds) {
                    had_error = true;
                }
            }
            if had_error { Err(()) } else { Ok(()) }
        }
        _ => Err(()),
    }
}

/// Shared structured target-path and `cwd` collector for Codex approval payloads so
/// confinement (`codex_file_change_paths_confined`) and classification
/// (`classify_codex_approval_request`) inspect the exact same paths.
fn collect_codex_target_paths_and_cwds(
    params: &Value,
    paths: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> Result<(), ()> {
    let mut had_error = contains_whitespace_padded_key(params);
    let trimmed_owned = had_error.then(|| trim_json_keys_merging_collisions(params));
    let params = trimmed_owned.as_ref().unwrap_or(params);
    let top_move_ctx = params
        .as_object()
        .is_some_and(|m| map_indicates_move(m, false));
    if let Some(changes) = params.get("changes")
        && collect_target_paths_from_changes(changes, paths, cwds, true, top_move_ctx).is_err()
    {
        had_error = true;
    }
    for batch_field in ["files", "paths"] {
        if let Some(batch_val) = params.get(batch_field)
            && !batch_val.is_null()
        {
            if batch_val.is_object() {
                had_error = true;
                let _ =
                    collect_target_paths_from_changes(batch_val, paths, cwds, true, top_move_ctx);
            } else if collect_target_paths_from_changes(batch_val, paths, cwds, false, top_move_ctx)
                .is_err()
            {
                had_error = true;
            }
        }
    }
    if let Some(map) = params.as_object() {
        if map_has_array_type_or_action(map) {
            had_error = true;
        }
        if push_optional_cwd_field(map, paths, cwds, top_move_ctx).is_err() {
            had_error = true;
        }
        let (_, direct_err) = push_string_path_fields(map, top_move_ctx, paths, cwds);
        had_error |= direct_err;
        if let Some(kind_val) = map.get("kind") {
            let (_, kind_err) = inspect_kind_value(kind_val, top_move_ctx, paths, cwds);
            had_error |= kind_err;
        }
    }
    if had_error { Err(()) } else { Ok(()) }
}

/// Verifies all target paths in a Codex file-change approval request remain strictly confined to
/// `workspace_root` (failing closed if any path escapes or if `changes` cannot be verified).
fn codex_file_change_paths_confined(params: &Value, workspace_root: Option<&str>) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    let ws = Path::new(ws_str);
    let mut paths = Vec::new();
    let mut raw_cwds = Vec::new();
    if collect_codex_target_paths_and_cwds(params, &mut paths, &mut raw_cwds).is_err() {
        return false;
    }
    verify_paths_and_cwds_confined(&paths, &raw_cwds, ws)
}

/// Normalizes ACP `toolCall.rawInput` into zero or more JSON objects (handling inline objects,
/// stringified JSON objects, and merged arrays from whitespace-padded key collisions). Returns
/// `(raw_objs, had_error)` where `had_error` is `true` for non-null, non-empty inputs that are
/// neither a single object nor a single JSON-encoded object.
fn normalize_acp_raw_input_objects(raw_input_val: Option<&Value>) -> (Vec<Value>, bool) {
    match raw_input_val {
        Some(Value::Object(map)) => (vec![Value::Object(map.clone())], false),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                (Vec::new(), false)
            } else if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
                if parsed.is_object() {
                    (vec![parsed], false)
                } else {
                    (Vec::new(), true)
                }
            } else {
                (Vec::new(), true)
            }
        }
        Some(Value::Array(arr)) => {
            let mut objs = Vec::new();
            for item in arr {
                let (mut item_objs, _) = normalize_acp_raw_input_objects(Some(item));
                objs.append(&mut item_objs);
            }
            (objs, true)
        }
        Some(Value::Null) | None => (Vec::new(), false),
        Some(_) => (Vec::new(), true),
    }
}

/// Shared structured target-path and `cwd` collector for ACP `session/request_permission`
/// payloads so confinement (`acp_permission_paths_confined`) and classification
/// (`classify_acp_permission_request`) inspect the exact same paths.
fn collect_acp_target_paths_and_cwds(
    tool_kind: &str,
    params: &Value,
    paths: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> Result<(), ()> {
    let mut had_error = contains_whitespace_padded_key(params);
    let trimmed_params_owned = had_error.then(|| trim_json_keys_merging_collisions(params));
    let params = trimmed_params_owned.as_ref().unwrap_or(params);
    let is_move_op = matches!(
        tool_kind.trim().to_ascii_lowercase().as_str(),
        "move" | "rename"
    );
    let tc_val = params.get("toolCall");
    if tc_val.is_some_and(Value::is_array) {
        had_error = true;
    }
    let mut tool_calls = Vec::new();
    collect_object_values(tc_val, &mut tool_calls);
    let mut normalized_raw_inputs: Vec<Value> = Vec::new();
    for tc in &tool_calls {
        for input_key in ["rawInput", "args"] {
            let (raw_input_objs, raw_input_err) =
                normalize_acp_raw_input_objects(tc.get(input_key));
            had_error |= raw_input_err;
            for raw in raw_input_objs {
                if contains_whitespace_padded_key(&raw) {
                    had_error = true;
                    normalized_raw_inputs.push(trim_json_keys_merging_collisions(&raw));
                } else {
                    normalized_raw_inputs.push(raw);
                }
            }
        }
    }
    let mut containers: Vec<&Value> =
        Vec::with_capacity(1 + tool_calls.len() + normalized_raw_inputs.len());
    containers.push(params);
    containers.extend(tool_calls.iter().copied());
    containers.extend(normalized_raw_inputs.iter());
    let inherited_move = is_move_op
        || containers
            .iter()
            .any(|c| c.as_object().is_some_and(|m| map_indicates_move(m, false)));
    for container in containers {
        if let Some(map) = container.as_object()
            && map_has_array_type_or_action(map)
        {
            had_error = true;
        }
        let container_move_ctx = inherited_move;
        if let Some(locs) = container.get("locations")
            && !locs.is_null()
            && collect_target_paths_from_changes(locs, paths, cwds, false, container_move_ctx)
                .is_err()
        {
            had_error = true;
        }
        if let Some(changes) = container.get("changes")
            && !changes.is_null()
            && collect_target_paths_from_changes(changes, paths, cwds, true, container_move_ctx)
                .is_err()
        {
            had_error = true;
        }
        for batch_field in ["files", "paths"] {
            if let Some(batch_val) = container.get(batch_field)
                && !batch_val.is_null()
            {
                if batch_val.is_object() {
                    had_error = true;
                    let _ = collect_target_paths_from_changes(
                        batch_val,
                        paths,
                        cwds,
                        true,
                        container_move_ctx,
                    );
                } else if collect_target_paths_from_changes(
                    batch_val,
                    paths,
                    cwds,
                    false,
                    container_move_ctx,
                )
                .is_err()
                {
                    had_error = true;
                }
            }
        }
        if let Some(map) = container.as_object() {
            if push_optional_cwd_field(map, paths, cwds, container_move_ctx).is_err() {
                had_error = true;
            }
            let (_, direct_err) = push_string_path_fields(map, container_move_ctx, paths, cwds);
            had_error |= direct_err;
            if let Some(kind_val) = map.get("kind") {
                let (_, kind_err) = inspect_kind_value(kind_val, container_move_ctx, paths, cwds);
                had_error |= kind_err;
            }
        }
    }
    if had_error { Err(()) } else { Ok(()) }
}

/// Verifies all file paths declared on an ACP `session/request_permission` payload (`locations`,
/// `changes`, direct path fields, and object or stringified-JSON `rawInput`) remain strictly
/// confined to `workspace_root` (failing closed when no verifiable target paths are present).
///
/// Generic `from`/`to`/`source`/`destination` keys are inspected ONLY when `tool_kind` or a
/// container/change object indicates a move/rename, so text-replace inputs
/// (`{ "from": "old text", "to": "new text" }`) never satisfy path checks.
fn acp_permission_paths_confined(
    tool_kind: &str,
    params: &Value,
    workspace_root: Option<&str>,
) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    let ws = Path::new(ws_str);
    let mut paths = Vec::new();
    let mut raw_cwds = Vec::new();
    if collect_acp_target_paths_and_cwds(tool_kind, params, &mut paths, &mut raw_cwds).is_err() {
        return false;
    }
    verify_paths_and_cwds_confined(&paths, &raw_cwds, ws)
}

/// Classifies a Codex server-to-client approval RPC by inspecting all relevant fields (`reason`,
/// `command` as string or array, `parsedCmd`, `changes`, top-level direct path/`files`/`paths`,
/// `summary`, `cwd`, and `grantRoot`) so `reason` can never shadow a privileged `command` or path
/// and the Decision Inbox card surfaces the full action.
fn classify_codex_approval_request(
    method: &str,
    params: &Value,
    secrets: &[&str],
) -> (ActionType, String) {
    let trimmed_owned =
        contains_whitespace_padded_key(params).then(|| trim_json_keys_merging_collisions(params));
    let params_view = trimmed_owned.as_ref().unwrap_or(params);
    let mut reasons = Vec::new();
    collect_non_empty_strings(params_view.get("reason"), &mut reasons);
    let mut unique_commands: Vec<String> = Vec::new();
    for key in ["command", "cmd", "parsedCmd"] {
        if let Some(c) = params_view.get(key).and_then(extract_command_value)
            && !unique_commands.contains(&c)
        {
            unique_commands.push(c);
        }
    }
    let top_move_ctx = params_view
        .as_object()
        .is_some_and(|m| map_indicates_move(m, false));
    let changes = params_view
        .get("changes")
        .and_then(|v| extract_changes_value_with_move(v, top_move_ctx));
    let mut top_level_paths = params_view
        .as_object()
        .map(|m| extract_direct_change_fields(m, false, top_move_ctx))
        .unwrap_or_default();
    for batch_field in ["files", "paths"] {
        if let Some(batch_val) = params_view.get(batch_field)
            && !batch_val.is_null()
            && let Some(extracted) = extract_changes_value_with_move(batch_val, top_move_ctx)
        {
            top_level_paths.push(extracted);
        }
    }
    let top_level_paths_str = (!top_level_paths.is_empty()).then(|| top_level_paths.join(", "));
    let mut summary_fields = Vec::new();
    collect_non_empty_strings(params_view.get("summary"), &mut summary_fields);
    let mut top_cwds = Vec::new();
    collect_non_empty_strings(params_view.get("cwd"), &mut top_cwds);
    let mut grant_roots = Vec::new();
    collect_non_empty_strings(params_view.get("grantRoot"), &mut grant_roots);
    let mut kind_strings = Vec::new();
    collect_non_empty_strings(params_view.get("kind"), &mut kind_strings);

    let mut collected_paths = Vec::new();
    let mut collected_cwds = Vec::new();
    let _ = collect_codex_target_paths_and_cwds(params, &mut collected_paths, &mut collected_cwds);
    let mut unique_collected_paths = Vec::new();
    for p in collected_paths {
        if !unique_collected_paths.contains(&p) {
            unique_collected_paths.push(p);
        }
    }
    let mut unique_collected_cwds = Vec::new();
    for c in collected_cwds {
        if !unique_collected_cwds.contains(&c) {
            unique_collected_cwds.push(c);
        }
    }
    let collected_paths_joined =
        (!unique_collected_paths.is_empty()).then(|| unique_collected_paths.join(" "));
    let collected_cwds_joined =
        (!unique_collected_cwds.is_empty()).then(|| unique_collected_cwds.join(" "));

    let mut classify_parts: Vec<&str> = Vec::new();
    for r in &reasons {
        classify_parts.push(r.as_str());
    }
    for k in &kind_strings {
        classify_parts.push(k.as_str());
    }
    for c in &unique_commands {
        classify_parts.push(c.as_str());
    }
    if let Some(ref ch) = changes {
        classify_parts.push(ch.as_str());
    }
    if let Some(ref tp) = top_level_paths_str {
        classify_parts.push(tp.as_str());
    }
    if let Some(ref cp) = collected_paths_joined {
        classify_parts.push(cp.as_str());
    }
    for s in &summary_fields {
        classify_parts.push(s.as_str());
    }
    for d in &top_cwds {
        classify_parts.push(d.as_str());
    }
    if let Some(ref cc) = collected_cwds_joined {
        classify_parts.push(cc.as_str());
    }
    for g in &grant_roots {
        classify_parts.push(g.as_str());
    }

    let classify_text = classify_parts.join(" ");
    let action = classify_approval_action(method, &classify_text);

    let mut summary_parts: Vec<String> = Vec::new();
    for r in &reasons {
        summary_parts.push(r.clone());
    }
    for c in &unique_commands {
        summary_parts.push(format!("command: `{c}`"));
    }
    if let Some(ref ch) = changes {
        summary_parts.push(format!("changes: {ch}"));
    }
    if let Some(ref tp) = top_level_paths_str {
        summary_parts.push(format!("paths: {tp}"));
    }
    let already_listed_paths: Vec<&str> = changes
        .iter()
        .flat_map(|ch| ch.split(", "))
        .chain(top_level_paths.iter().flat_map(|tp| tp.split(", ")))
        .map(str::trim)
        .collect();
    let uncovered_paths: Vec<&str> = unique_collected_paths
        .iter()
        .map(String::as_str)
        .filter(|p| !already_listed_paths.contains(p))
        .collect();
    if !uncovered_paths.is_empty() {
        summary_parts.push(format!("paths: {}", uncovered_paths.join(", ")));
    }
    for s in &summary_fields {
        if !reasons.contains(s) {
            summary_parts.push(s.clone());
        }
    }
    for d in &top_cwds {
        summary_parts.push(format!("cwd: {d}"));
    }
    let uncovered_cwds: Vec<&str> = unique_collected_cwds
        .iter()
        .map(String::as_str)
        .filter(|c| !top_cwds.iter().any(|d| d == *c))
        .collect();
    if !uncovered_cwds.is_empty() {
        summary_parts.push(format!("cwd: {}", uncovered_cwds.join(", ")));
    }
    for g in &grant_roots {
        summary_parts.push(format!("grantRoot: {g}"));
    }
    let raw_summary = if summary_parts.is_empty() {
        format!("Codex requested approval via `{method}`")
    } else {
        summary_parts.join(" | ")
    };
    (action, sanitize_provider_text(&raw_summary, secrets))
}

/// Appends `chunk` onto `accumulated` while capping total buffered bytes at `max_bytes` on a
/// valid UTF-8 character boundary to prevent runaway stream OOMs.
fn push_bounded_accumulated(accumulated: &mut String, chunk: &str, max_bytes: usize) {
    let remaining = max_bytes.saturating_sub(accumulated.len());
    if remaining == 0 || chunk.is_empty() {
        return;
    }
    if chunk.len() <= remaining {
        accumulated.push_str(chunk);
        return;
    }
    let mut end = remaining;
    while end > 0 && !chunk.is_char_boundary(end) {
        end -= 1;
    }
    accumulated.push_str(&chunk[..end]);
}

/// Computes the minimal newline separator needed to place `next_delta` in a distinct paragraph
/// after `accumulated` when a non-text boundary (tool call, reasoning block, plan update, or new
/// assistant message item) occurred between streamed text blocks.
fn paragraph_break_separator(accumulated: &str, next_delta: &str) -> &'static str {
    if accumulated.is_empty() || next_delta.is_empty() {
        return "";
    }
    if accumulated.ends_with("\n\n")
        || next_delta.starts_with("\n\n")
        || (accumulated.ends_with('\n') && next_delta.starts_with('\n'))
    {
        return "";
    }
    if accumulated.ends_with('\n') || next_delta.starts_with('\n') {
        return "\n";
    }
    "\n\n"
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

fn desired_acp_mode_for_autonomy(
    autonomy: ChatAutonomyMode,
    active_mode: Option<&str>,
    available_modes: &[String],
) -> Option<&'static str> {
    let active = active_mode.map(|mode| match mode {
        "plan" => AcpSessionMode::Plan,
        "accept-edits" => AcpSessionMode::AcceptEdits,
        "ask" => AcpSessionMode::Ask,
        "default" => AcpSessionMode::Default,
        "agent" => AcpSessionMode::Agent,
        _ => AcpSessionMode::Other,
    });
    let available = AcpAvailableSessionModes {
        has_plan: available_modes.iter().any(|m| m == "plan"),
        has_default: available_modes.iter().any(|m| m == "default"),
        has_agent: available_modes.iter().any(|m| m == "agent"),
    };
    kernel_acp::resolve_desired_acp_session_mode(autonomy_to_kernel(autonomy), active, available)
        .and_then(AcpSessionMode::as_str)
}

fn extract_acp_usage_update(update: &Value) -> Option<(u64, u64)> {
    let max_tokens = update
        .get("size")
        .or_else(|| update.get("maxTokens"))
        .or_else(|| update.get("max_tokens"))
        .or_else(|| update.get("contextWindow"))
        .or_else(|| update.get("context_window"))
        .or_else(|| update.get("modelContextWindow"))
        .or_else(|| update.get("model_context_window"))
        .and_then(Value::as_u64)
        .filter(|&v| v > 0)?;

    let used_tokens = update
        .get("used")
        .or_else(|| update.get("usedTokens"))
        .or_else(|| update.get("used_tokens"))
        .or_else(|| update.get("totalTokens"))
        .or_else(|| update.get("total_tokens"))
        .or_else(|| update.pointer("/_meta/antigravity/turnUsage/totalTokens"))
        .or_else(|| update.pointer("/_meta/antigravity/turnUsage/total_tokens"))
        .and_then(Value::as_u64)
        .or_else(|| {
            let turn_usage = update
                .pointer("/_meta/antigravity/turnUsage")
                .unwrap_or(update);
            let input = turn_usage
                .get("inputTokens")
                .or_else(|| turn_usage.get("input_tokens"))
                .and_then(Value::as_u64);
            let output = turn_usage
                .get("outputTokens")
                .or_else(|| turn_usage.get("output_tokens"))
                .and_then(Value::as_u64);
            match (input, output) {
                (Some(i), Some(o)) => Some(i.saturating_add(o)),
                (Some(i), None) => Some(i),
                (None, Some(o)) => Some(o),
                (None, None) => None,
            }
        })?;

    Some((used_tokens, max_tokens))
}

fn extract_acp_prompt_result_used_tokens(result: &Value) -> Option<u64> {
    let usage = result.get("usage")?;
    usage
        .get("totalTokens")
        .or_else(|| usage.get("total_tokens"))
        .or_else(|| usage.get("usedTokens"))
        .or_else(|| usage.get("used_tokens"))
        .and_then(Value::as_u64)
        .or_else(|| {
            let input = usage
                .get("inputTokens")
                .or_else(|| usage.get("input_tokens"))
                .and_then(Value::as_u64);
            let output = usage
                .get("outputTokens")
                .or_else(|| usage.get("output_tokens"))
                .and_then(Value::as_u64);
            match (input, output) {
                (Some(i), Some(o)) => Some(i.saturating_add(o)),
                (Some(i), None) => Some(i),
                (None, Some(o)) => Some(o),
                (None, None) => None,
            }
        })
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

struct ExtractedAcpPermissionOptions {
    availability: PermissionOptionAvailability,
    allow_once_id: Option<String>,
    allow_always_id: Option<String>,
    reject_once_id: Option<String>,
    reject_always_id: Option<String>,
}

/// Extracts typed option availability and first valid non-empty `optionId` per ACP permission
/// kind (`allow_once`, `allow_always`, `reject_once`, `reject_always`).
fn extract_acp_permission_options(params: &Value) -> ExtractedAcpPermissionOptions {
    let mut allow_once_id: Option<String> = None;
    let mut allow_always_id: Option<String> = None;
    let mut reject_once_id: Option<String> = None;
    let mut reject_always_id: Option<String> = None;

    if let Some(opts) = params.get("options").and_then(Value::as_array) {
        for opt in opts {
            let Some(kind) = opt.get("kind").and_then(Value::as_str) else {
                continue;
            };
            let Some(option_id) = opt
                .get("optionId")
                .and_then(Value::as_str)
                .filter(|id| !id.trim().is_empty())
            else {
                continue;
            };
            match kind {
                "allow_once" if allow_once_id.is_none() => {
                    allow_once_id = Some(option_id.to_string());
                }
                "allow_always" if allow_always_id.is_none() => {
                    allow_always_id = Some(option_id.to_string());
                }
                "reject_once" if reject_once_id.is_none() => {
                    reject_once_id = Some(option_id.to_string());
                }
                "reject_always" if reject_always_id.is_none() => {
                    reject_always_id = Some(option_id.to_string());
                }
                _ => {}
            }
        }
    }

    ExtractedAcpPermissionOptions {
        availability: PermissionOptionAvailability {
            has_allow_once: allow_once_id.is_some(),
            has_allow_always: allow_always_id.is_some(),
            has_reject_once: reject_once_id.is_some(),
            has_reject_always: reject_always_id.is_some(),
        },
        allow_once_id,
        allow_always_id,
        reject_once_id,
        reject_always_id,
    }
}

fn build_acp_chat_permission_response_for_selection(
    id: &Value,
    extracted: &ExtractedAcpPermissionOptions,
    selection: PermissionOptionSelection,
) -> Value {
    let selected_id = match selection {
        PermissionOptionSelection::AllowOnce => extracted.allow_once_id.as_deref(),
        PermissionOptionSelection::AllowAlways => extracted.allow_always_id.as_deref(),
        PermissionOptionSelection::RejectOnce => extracted.reject_once_id.as_deref(),
        PermissionOptionSelection::RejectAlways => extracted.reject_always_id.as_deref(),
        PermissionOptionSelection::Cancelled => None,
    };
    let outcome = match selected_id {
        Some(option_id) => json!({
            "outcome": "selected",
            "optionId": option_id,
        }),
        None => json!({ "outcome": "cancelled" }),
    };
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": { "outcome": outcome },
    })
}

fn build_acp_chat_permission_response(id: &Value, params: &Value, allow: bool) -> Value {
    let extracted = extract_acp_permission_options(params);
    let grant = if allow {
        PermissionGrantPolicy::AllowOnceOnly
    } else {
        PermissionGrantPolicy::Reject
    };
    let selection = kernel_acp::select_permission_option(extracted.availability, grant);
    build_acp_chat_permission_response_for_selection(id, &extracted, selection)
}

fn extract_acp_content_text(val: &Value) -> Option<String> {
    if let Some(text) = val.as_str() {
        return Some(text.to_string());
    }
    if let Some(text) = val.get("text").and_then(Value::as_str) {
        return Some(text.to_string());
    }
    if let Some(items) = val.as_array() {
        let mut out = String::new();
        for item in items {
            if let Some(t) = item.get("text").and_then(Value::as_str) {
                out.push_str(t);
            } else if let Some(inner) = item.get("content").and_then(extract_acp_content_text) {
                out.push_str(&inner);
            }
        }
        if !out.is_empty() {
            return Some(out);
        }
    }
    None
}

const MAX_TOOL_FAILURE_SUMMARY_CHARS: usize = 500;
const MAX_TRACKED_ACP_TOOL_NAMES: usize = 256;

fn is_failed_tool_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "failed" | "error" | "cancelled" | "canceled" | "declined" | "rejected" | "blocked"
    )
}

fn is_acp_failed_tool_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "failed" | "error" | "cancelled" | "canceled" | "declined" | "rejected"
    )
}

fn is_terminal_tool_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "completed" | "succeeded"
    ) || is_acp_failed_tool_status(status)
}

fn is_generic_tool_label(label: &str) -> bool {
    let lower = label.trim().to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "" | "tool"
            | "mcp"
            | "mcp tool"
            | "mcp_tool"
            | "mcptoolcall"
            | "mcp_tool_call"
            | "call_mcp_tool"
            | "execute"
            | "other"
    )
}

fn format_mcp_tool_name(server: Option<&str>, tool: &str) -> String {
    let tool = tool.trim();
    let server = server.map(str::trim).filter(|s| !s.is_empty());
    match server {
        Some(srv)
            if !srv.eq_ignore_ascii_case("dispatch")
                && !tool
                    .split_once(':')
                    .is_some_and(|(prefix, _)| prefix.eq_ignore_ascii_case(srv)) =>
        {
            format!("{srv}:{tool}")
        }
        _ => tool.to_string(),
    }
}

fn extract_mcp_title_tool_name(title: &str) -> Option<String> {
    let trimmed = title.trim();
    let prefix_len = "mcp tool".len();
    if !trimmed
        .get(..prefix_len)
        .is_some_and(|p| p.eq_ignore_ascii_case("mcp tool"))
    {
        return None;
    }
    let after_prefix = &trimmed[prefix_len..];
    if !after_prefix.starts_with([' ', ':', '-', '/']) {
        return None;
    }
    let rest = after_prefix.trim_start_matches([' ', ':', '-', '/']).trim();
    if rest.is_empty() || rest.chars().any(char::is_whitespace) {
        return None;
    }
    if let Some((srv, tool)) = rest.split_once(':') {
        let tool = tool.trim();
        if tool.is_empty() {
            return None;
        }
        return Some(format_mcp_tool_name(Some(srv), tool));
    }
    Some(rest.to_string())
}

fn extract_tool_error_text(val: &Value) -> Option<String> {
    extract_tool_error_text_bounded(val, 0)
}

fn extract_tool_error_text_bounded(val: &Value, depth: u8) -> Option<String> {
    if depth >= 4 {
        return None;
    }
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        }
        Value::Object(map) => {
            if let Some(err) = map.get("error")
                && let Some(text) = extract_tool_error_text_bounded(err, depth + 1)
            {
                return Some(text);
            }
            for key in [
                "message",
                "detail",
                "reason",
                "errorMessage",
                "error_message",
                "stderr",
                "text",
                "summary",
                "aggregatedOutput",
                "aggregated_output",
                "output",
            ] {
                if let Some(v) = map.get(key)
                    && let Some(text) = extract_tool_error_text_bounded(v, depth + 1)
                {
                    return Some(text);
                }
            }
            if let Some(content) = map.get("content")
                && let Some(text) = extract_acp_content_text(content)
            {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
            if let Some(data) = map.get("data")
                && let Some(text) = extract_tool_error_text_bounded(data, depth + 1)
            {
                return Some(text);
            }
            if let Some(code) = map.get("code").and_then(Value::as_str) {
                let trimmed = code.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
            None
        }
        Value::Array(items) => {
            if let Some(text) = extract_acp_content_text(val) {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
            let parts: Vec<String> = items
                .iter()
                .filter_map(|item| extract_tool_error_text_bounded(item, depth + 1))
                .collect();
            if parts.is_empty() {
                None
            } else {
                Some(parts.join("\n"))
            }
        }
        _ => None,
    }
}

fn sanitize_failure_summary_uncapped(raw: &str, secrets: &[&str]) -> Option<String> {
    let sanitized = sanitize_provider_text(raw, secrets);
    let trimmed = sanitized.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn sanitize_and_cap_failure_summary(raw: &str, secrets: &[&str]) -> Option<String> {
    let trimmed = sanitize_failure_summary_uncapped(raw, secrets)?;
    let mut chars = trimmed.chars();
    let capped: String = chars
        .by_ref()
        .take(MAX_TOOL_FAILURE_SUMMARY_CHARS)
        .collect();
    if chars.next().is_some() {
        let prefix: String = capped
            .chars()
            .take(MAX_TOOL_FAILURE_SUMMARY_CHARS.saturating_sub(3))
            .collect();
        Some(format!("{prefix}..."))
    } else {
        Some(capped)
    }
}

fn extract_acp_mcp_tool_name(update: &Value) -> Option<String> {
    let name_str = update.get("name").and_then(Value::as_str).map(str::trim);
    let title_str = update.get("title").and_then(Value::as_str).map(str::trim);
    let kind_str = update.get("kind").and_then(Value::as_str).map(str::trim);

    let is_mcp_wrapper = name_str.is_some_and(|n| {
        n.eq_ignore_ascii_case("call_mcp_tool")
            || n.eq_ignore_ascii_case("mcpToolCall")
            || n.eq_ignore_ascii_case("mcp_tool_call")
    }) || kind_str.is_some_and(|k| {
        k.eq_ignore_ascii_case("mcp")
            || k.eq_ignore_ascii_case("mcp_tool")
            || k.eq_ignore_ascii_case("mcpToolCall")
            || k.eq_ignore_ascii_case("mcp_tool_call")
    }) || title_str.is_some_and(|t| {
        let prefix_len = "mcp tool".len();
        (t.get(..prefix_len)
            .is_some_and(|p| p.eq_ignore_ascii_case("mcp tool"))
            && (t.len() == prefix_len || t[prefix_len..].starts_with([' ', ':', '-', '/'])))
            || t.eq_ignore_ascii_case("call_mcp_tool")
    });

    let server_keys = [
        "ServerName",
        "serverName",
        "server_name",
        "server",
        "mcpServer",
        "mcp_server",
    ];
    let top_server = first_non_empty_str(update, &server_keys);

    for key in ["rawInput", "raw_input", "args", "arguments", "input"] {
        if let Some(obj) = update.get(key).filter(|v| v.is_object()) {
            let tool = if is_mcp_wrapper {
                first_non_empty_str(obj, &["ToolName", "toolName", "tool_name", "tool"])
            } else {
                first_non_empty_str(obj, &["ToolName"]).or_else(|| {
                    first_non_empty_str(obj, &server_keys)
                        .and_then(|_| first_non_empty_str(obj, &["toolName", "tool_name", "tool"]))
                })
            };
            if let Some(tool) = tool {
                let server = first_non_empty_str(obj, &server_keys).or_else(|| top_server.clone());
                return Some(format_mcp_tool_name(server.as_deref(), &tool));
            }
        }
    }

    if is_mcp_wrapper
        && let Some(tool) =
            first_non_empty_str(update, &["ToolName", "toolName", "tool_name", "tool"])
    {
        return Some(format_mcp_tool_name(top_server.as_deref(), &tool));
    }

    if let Some(title) = title_str
        && let Some(title_tool) = extract_mcp_title_tool_name(title)
    {
        return Some(format_mcp_tool_name(top_server.as_deref(), &title_tool));
    }

    None
}

fn extract_acp_tool_name(update: &Value, tracked_name: Option<&str>) -> String {
    if let Some(mcp_tool) = extract_acp_mcp_tool_name(update) {
        return mcp_tool;
    }

    if let Some(tracked) = tracked_name.map(str::trim).filter(|s| !s.is_empty()) {
        return tracked.to_string();
    }

    let title = update
        .get("title")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let name = update
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let kind = update
        .get("kind")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let Some(t) = title.filter(|s| !is_generic_tool_label(s)) {
        return t.to_string();
    }
    if let Some(n) = name.filter(|s| !is_generic_tool_label(s)) {
        return n.to_string();
    }

    title.or(name).or(kind).unwrap_or("tool").to_string()
}

fn extract_acp_tool_summary(
    update: &Value,
    succeeded: bool,
    allow_content_on_success: bool,
    secrets: &[&str],
) -> Option<String> {
    let non_generic_title = || {
        update
            .get("title")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| {
                !s.is_empty()
                    && !is_generic_tool_label(s)
                    && extract_mcp_title_tool_name(s).is_none()
            })
            .map(str::to_string)
    };

    if !succeeded {
        let raw = update
            .get("error")
            .and_then(extract_tool_error_text)
            .or_else(|| first_non_empty_str(update, &["reason", "message"]))
            .or_else(|| {
                update
                    .get("summary")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !is_generic_tool_label(s))
                    .map(str::to_string)
            })
            .or_else(|| {
                ["rawOutput", "raw_output", "output", "result"]
                    .into_iter()
                    .find_map(|k| update.get(k).and_then(extract_tool_error_text))
            })
            .or_else(|| {
                update
                    .get("content")
                    .and_then(extract_acp_content_text)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            })
            .or_else(non_generic_title)?;
        return sanitize_failure_summary_uncapped(&raw, secrets);
    }

    update
        .get("summary")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(non_generic_title)
        .or_else(|| {
            allow_content_on_success
                .then(|| {
                    update
                        .get("content")
                        .and_then(extract_acp_content_text)
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                })
                .flatten()
        })
}

fn acp_update_indicates_failure(update: &Value, status: Option<&str>) -> bool {
    if status.is_some_and(is_acp_failed_tool_status) {
        return true;
    }
    if update
        .get("error")
        .and_then(extract_tool_error_text)
        .is_some()
    {
        return true;
    }
    ["rawOutput", "raw_output", "result"]
        .into_iter()
        .any(|key| {
            update
                .get(key)
                .and_then(|v| v.get("isError").or_else(|| v.get("is_error")))
                .and_then(Value::as_bool)
                == Some(true)
        })
}

/// Normalizes an ACP v1 `session/update` JSON-RPC notification into a [`ChatTurnEvent`].
pub fn normalize_acp_notification(method: &str, params: &Value) -> Option<ChatTurnEvent> {
    let mut active_subagents = HashMap::new();
    let mut active_tool_names = HashMap::new();
    normalize_acp_notification_with_state(
        method,
        params,
        &mut active_subagents,
        &mut active_tool_names,
    )
}

/// Stateful per-turn ACP `session/update` normalizer that tracks active sub-agent
/// `toolCallId -> role` entries so sparse `tool_call_update` frames (omitting `kind`/`name`/`title`)
/// still resolve cleanly to [`ChatTurnEvent::SubAgentUpdated`].
pub fn normalize_acp_notification_with_subagents(
    method: &str,
    params: &Value,
    active_subagents: &mut HashMap<String, String>,
) -> Option<ChatTurnEvent> {
    let mut active_tool_names = HashMap::new();
    normalize_acp_notification_with_state(method, params, active_subagents, &mut active_tool_names)
}

fn normalize_acp_notification_with_state(
    method: &str,
    params: &Value,
    active_subagents: &mut HashMap<String, String>,
    active_tool_names: &mut HashMap<String, String>,
) -> Option<ChatTurnEvent> {
    normalize_acp_notification_with_state_and_secrets(
        method,
        params,
        active_subagents,
        active_tool_names,
        &[],
    )
}

fn normalize_acp_notification_with_state_and_secrets(
    method: &str,
    params: &Value,
    active_subagents: &mut HashMap<String, String>,
    active_tool_names: &mut HashMap<String, String>,
    secrets: &[&str],
) -> Option<ChatTurnEvent> {
    if method != "session/update" {
        return None;
    }
    let update = params.get("update")?;
    let kind = update.get("sessionUpdate").and_then(Value::as_str)?;
    match kind {
        "agent_message_chunk" => {
            let delta = update
                .get("content")
                .and_then(extract_acp_content_text)
                .or_else(|| {
                    update
                        .get("text")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })?;
            Some(ChatTurnEvent::DeltaText { delta })
        }
        "tool_call" => {
            let call_id = update
                .get("toolCallId")
                .or_else(|| update.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("tool_call")
                .to_string();
            let tool_name =
                extract_acp_tool_name(update, active_tool_names.get(&call_id).map(String::as_str));
            let status = update.get("status").and_then(Value::as_str);
            let is_terminal = status.is_some_and(is_terminal_tool_status);
            let failed = is_terminal && acp_update_indicates_failure(update, status);
            let summary = extract_acp_tool_summary(update, !failed, false, secrets);
            if is_subagent_descriptor(
                update.get("kind").and_then(Value::as_str),
                update.get("name").and_then(Value::as_str),
                update.get("title").and_then(Value::as_str),
            ) {
                let role = extract_subagent_role(update, &tool_name);
                let sub_status = if failed {
                    "failed"
                } else if is_terminal {
                    "completed"
                } else {
                    "running"
                };
                if sub_status == "running" {
                    active_subagents.insert(call_id.clone(), role.clone());
                } else {
                    active_subagents.remove(&call_id);
                }
                return Some(ChatTurnEvent::SubAgentUpdated {
                    sub_agent_id: call_id,
                    role,
                    status: sub_status.to_string(),
                    summary,
                });
            }
            if is_terminal {
                active_tool_names.remove(&call_id);
                Some(ChatTurnEvent::ToolCallCompleted {
                    call_id,
                    tool_name,
                    succeeded: !failed,
                    summary,
                })
            } else {
                if !is_generic_tool_label(&tool_name)
                    && (active_tool_names.contains_key(&call_id)
                        || active_tool_names.len() < MAX_TRACKED_ACP_TOOL_NAMES)
                {
                    active_tool_names.insert(call_id.clone(), tool_name.clone());
                }
                Some(ChatTurnEvent::ToolCallStarted {
                    call_id,
                    tool_name,
                    summary,
                })
            }
        }
        "tool_call_update" => {
            let status = update.get("status").and_then(Value::as_str)?;
            let call_id = update
                .get("toolCallId")
                .or_else(|| update.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("tool_call")
                .to_string();
            let tool_name =
                extract_acp_tool_name(update, active_tool_names.get(&call_id).map(String::as_str));
            let is_terminal = is_terminal_tool_status(status);
            let failed = is_terminal && acp_update_indicates_failure(update, Some(status));
            let summary = extract_acp_tool_summary(update, !failed, true, secrets);
            let tracked_role = active_subagents.get(&call_id).cloned();
            if tracked_role.is_some()
                || is_subagent_descriptor(
                    update.get("kind").and_then(Value::as_str),
                    update.get("name").and_then(Value::as_str),
                    update.get("title").and_then(Value::as_str),
                )
            {
                let role = if let Some(ref existing_role) = tracked_role {
                    extract_explicit_subagent_role(update).unwrap_or_else(|| existing_role.clone())
                } else {
                    extract_subagent_role(update, &tool_name)
                };
                let sub_status = if failed {
                    "failed"
                } else if is_terminal {
                    "completed"
                } else {
                    match status.trim().to_ascii_lowercase().as_str() {
                        "running" | "in_progress" | "queued" | "started" => "running",
                        _ => return None,
                    }
                };
                if sub_status == "running" {
                    active_subagents.insert(call_id.clone(), role.clone());
                } else {
                    active_subagents.remove(&call_id);
                }
                return Some(ChatTurnEvent::SubAgentUpdated {
                    sub_agent_id: call_id,
                    role,
                    status: sub_status.to_string(),
                    summary,
                });
            }
            if !is_terminal {
                if !is_generic_tool_label(&tool_name)
                    && (active_tool_names.contains_key(&call_id)
                        || active_tool_names.len() < MAX_TRACKED_ACP_TOOL_NAMES)
                {
                    active_tool_names.insert(call_id.clone(), tool_name);
                }
                return None;
            }
            active_tool_names.remove(&call_id);
            Some(ChatTurnEvent::ToolCallCompleted {
                call_id,
                tool_name,
                succeeded: !failed,
                summary,
            })
        }
        "usage_update" => {
            let (used_tokens, max_tokens) = extract_acp_usage_update(update)?;
            Some(ChatTurnEvent::ContextUsageUpdated {
                used_tokens,
                max_tokens,
            })
        }
        _ => None,
    }
}

/// Scrubs every string field on a provider-emitted [`ChatTurnEvent`] against ephemeral secrets
/// (including MCP worker bearer tokens and provider API keys) before emitting onto the session bus.
pub fn sanitize_provider_event(ev: ChatTurnEvent, secrets: &[&str]) -> ChatTurnEvent {
    match ev {
        ChatTurnEvent::TurnStarted {
            runtime_kind,
            model,
            resumed_session,
        } => ChatTurnEvent::TurnStarted {
            runtime_kind,
            model: model.map(|m| sanitize_provider_text(&m, secrets)),
            resumed_session,
        },
        ChatTurnEvent::DeltaText { delta } => ChatTurnEvent::DeltaText {
            delta: sanitize_provider_text(&delta, secrets),
        },
        ChatTurnEvent::ToolCallStarted {
            call_id,
            tool_name,
            summary,
        } => ChatTurnEvent::ToolCallStarted {
            call_id: sanitize_provider_text(&call_id, secrets),
            tool_name: sanitize_provider_text(&tool_name, secrets),
            summary: summary.map(|s| sanitize_provider_text(&s, secrets)),
        },
        ChatTurnEvent::ToolCallCompleted {
            call_id,
            tool_name,
            succeeded,
            summary,
        } => ChatTurnEvent::ToolCallCompleted {
            call_id: sanitize_provider_text(&call_id, secrets),
            tool_name: sanitize_provider_text(&tool_name, secrets),
            succeeded,
            summary: summary.and_then(|s| {
                if succeeded {
                    Some(sanitize_provider_text(&s, secrets))
                } else {
                    sanitize_and_cap_failure_summary(&s, secrets)
                }
            }),
        },
        ChatTurnEvent::ApprovalRequested {
            decision_card_id,
            action,
            summary,
            repository,
        } => ChatTurnEvent::ApprovalRequested {
            decision_card_id,
            action,
            summary: sanitize_provider_text(&summary, secrets),
            repository: repository.map(|r| sanitize_provider_text(&r, secrets)),
        },
        ChatTurnEvent::ApprovalResolved {
            decision_card_id,
            approved,
            resolution,
            reason,
        } => ChatTurnEvent::ApprovalResolved {
            decision_card_id,
            approved,
            resolution: sanitize_provider_text(&resolution, secrets),
            reason: reason.map(|r| sanitize_provider_text(&r, secrets)),
        },
        ChatTurnEvent::CheckpointCreated {
            checkpoint_ref,
            commit_sha,
            summary,
        } => ChatTurnEvent::CheckpointCreated {
            checkpoint_ref: sanitize_provider_text(&checkpoint_ref, secrets),
            commit_sha: commit_sha.map(|s| sanitize_provider_text(&s, secrets)),
            summary: summary.map(|s| sanitize_provider_text(&s, secrets)),
        },
        ChatTurnEvent::ContextUsageUpdated {
            used_tokens,
            max_tokens,
        } => ChatTurnEvent::ContextUsageUpdated {
            used_tokens,
            max_tokens,
        },
        ChatTurnEvent::ContextCompacted {
            used_tokens,
            max_tokens,
            compacted_at,
            summary,
            compacted_through_message_seq,
            preserve_runtime_handle,
        } => ChatTurnEvent::ContextCompacted {
            used_tokens,
            max_tokens,
            compacted_at,
            summary: summary.map(|s| sanitize_provider_text(&s, secrets)),
            compacted_through_message_seq,
            preserve_runtime_handle,
        },
        ChatTurnEvent::SubAgentUpdated {
            sub_agent_id,
            role,
            status,
            summary,
        } => {
            let safe_status = sanitize_provider_text(&status, secrets);
            let is_failed = is_failed_tool_status(&safe_status);
            ChatTurnEvent::SubAgentUpdated {
                sub_agent_id: sanitize_provider_text(&sub_agent_id, secrets),
                role: sanitize_provider_text(&role, secrets),
                status: safe_status,
                summary: summary.and_then(|s| {
                    if is_failed {
                        sanitize_and_cap_failure_summary(&s, secrets)
                    } else {
                        Some(sanitize_provider_text(&s, secrets))
                    }
                }),
            }
        }
        ChatTurnEvent::CommsRoomOpened {
            room_id,
            title,
            topic,
            participant_agent_ids,
        } => ChatTurnEvent::CommsRoomOpened {
            room_id,
            title: sanitize_provider_text(&title, secrets),
            topic: sanitize_provider_text(&topic, secrets),
            participant_agent_ids,
        },
        ChatTurnEvent::CommsRoomClosed {
            room_id,
            title,
            summary,
            closed_by_agent_name,
        } => ChatTurnEvent::CommsRoomClosed {
            room_id,
            title: sanitize_provider_text(&title, secrets),
            summary: summary.map(|s| sanitize_provider_text(&s, secrets)),
            closed_by_agent_name: closed_by_agent_name.map(|s| sanitize_provider_text(&s, secrets)),
        },
        ChatTurnEvent::QuestionRequested {
            question_id,
            source_kind,
            comms_room_id,
            comms_room_title,
            title,
        } => ChatTurnEvent::QuestionRequested {
            question_id,
            source_kind,
            comms_room_id,
            comms_room_title: comms_room_title.map(|s| sanitize_provider_text(&s, secrets)),
            title: sanitize_provider_text(&title, secrets),
        },
        ChatTurnEvent::QuestionAnswered {
            question_id,
            source_kind,
            comms_room_id,
            status,
        } => ChatTurnEvent::QuestionAnswered {
            question_id,
            source_kind,
            comms_room_id,
            status,
        },
        ChatTurnEvent::TurnCompleted { final_text, model } => ChatTurnEvent::TurnCompleted {
            final_text: sanitize_provider_text(&final_text, secrets),
            model: model.map(|m| sanitize_provider_text(&m, secrets)),
        },
        ChatTurnEvent::TurnInterrupted {
            partial_text,
            reason,
        } => ChatTurnEvent::TurnInterrupted {
            partial_text: partial_text.map(|t| sanitize_provider_text(&t, secrets)),
            reason: sanitize_provider_text(&reason, secrets),
        },
        ChatTurnEvent::TurnFailed { error, retryable } => ChatTurnEvent::TurnFailed {
            error: sanitize_provider_text(&error, secrets),
            retryable,
        },
    }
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

fn classify_acp_permission_request(
    params: &Value,
    secrets: &[&str],
) -> (String, ActionType, String) {
    let trimmed_params_owned =
        contains_whitespace_padded_key(params).then(|| trim_json_keys_merging_collisions(params));
    let params_view = trimmed_params_owned.as_ref().unwrap_or(params);
    let mut tool_calls = Vec::new();
    collect_object_values(params_view.get("toolCall"), &mut tool_calls);
    let mut kind_strings = Vec::new();
    let mut titles = Vec::new();
    let mut raw_input_hints = Vec::new();
    let mut normalized_raw_inputs: Vec<Value> = Vec::new();
    let mut collect_input_container = |container: &Value| {
        for input_key in ["rawInput", "input", "args"] {
            if let Some(ri) = container.get(input_key)
                && !ri.is_null()
            {
                let hint = match ri.as_str() {
                    Some(s) => s.to_string(),
                    None => ri.to_string(),
                };
                if !hint.is_empty() && !raw_input_hints.contains(&hint) {
                    raw_input_hints.push(hint);
                }
                let (raw_input_objs, _) = normalize_acp_raw_input_objects(Some(ri));
                for raw in raw_input_objs {
                    if contains_whitespace_padded_key(&raw) {
                        normalized_raw_inputs.push(trim_json_keys_merging_collisions(&raw));
                    } else {
                        normalized_raw_inputs.push(raw);
                    }
                }
            }
        }
    };
    for tc in &tool_calls {
        collect_non_empty_strings(tc.get("kind"), &mut kind_strings);
        collect_non_empty_strings(tc.get("title"), &mut titles);
        collect_input_container(tc);
    }
    collect_input_container(params_view);
    // Rank multiple collided `kind` strings in 3 tiers so `AutoEdit` and classification always
    // observe the most privileged operation:
    //   1. Non-auto-approvable kinds (`execute`, `terminal`, unknown)
    //   2. Mutating local-file kinds (`write`, `edit`, `delete`, `move`, `patch`)
    //   3. Remaining kinds (`read`, `search`)
    let tool_kind = kind_strings
        .iter()
        .find(|k| !should_auto_approve_in_auto_edit(k, ActionType::PushCode, true))
        .or_else(|| {
            kind_strings
                .iter()
                .find(|k| !matches!(k.trim().to_ascii_lowercase().as_str(), "read" | "search"))
        })
        .or_else(|| kind_strings.first())
        .cloned()
        .unwrap_or_default();

    let mut structured_paths = Vec::new();
    let mut structured_cwds = Vec::new();
    let _ = collect_acp_target_paths_and_cwds(
        &tool_kind,
        params,
        &mut structured_paths,
        &mut structured_cwds,
    );
    let mut unique_paths = Vec::new();
    for p in structured_paths {
        if !unique_paths.contains(&p) {
            unique_paths.push(p);
        }
    }
    let mut unique_cwds = Vec::new();
    for c in structured_cwds {
        if !unique_cwds.contains(&c) {
            unique_cwds.push(c);
        }
    }
    let mut reasons = Vec::new();
    collect_non_empty_strings(params_view.get("reason"), &mut reasons);
    let mut summary_fields = Vec::new();
    collect_non_empty_strings(params_view.get("summary"), &mut summary_fields);
    let mut unique_commands: Vec<String> = Vec::new();
    let mut cmd_containers: Vec<&Value> =
        Vec::with_capacity(1 + tool_calls.len() + normalized_raw_inputs.len());
    cmd_containers.push(params_view);
    cmd_containers.extend(tool_calls.iter().copied());
    cmd_containers.extend(normalized_raw_inputs.iter());
    for container in cmd_containers {
        for key in ["command", "cmd", "CommandLine", "parsedCmd", "argv"] {
            if let Some(c) = container.get(key).and_then(extract_command_value)
                && !unique_commands.contains(&c)
            {
                unique_commands.push(c);
            }
        }
    }
    let base_summary = titles
        .first()
        .cloned()
        .or_else(|| reasons.first().cloned())
        .or_else(|| unique_commands.first().cloned())
        .or_else(|| summary_fields.first().cloned())
        .unwrap_or_else(|| "Antigravity ACP requested tool permission".to_string());

    let mut classify_parts: Vec<String> = vec![base_summary.clone()];
    for t in &titles {
        if *t != base_summary {
            classify_parts.push(t.clone());
        }
    }
    for k in &kind_strings {
        if *k != tool_kind {
            classify_parts.push(k.clone());
        }
    }
    for r in &reasons {
        if *r != base_summary {
            classify_parts.push(r.clone());
        }
    }
    for c in &unique_commands {
        if *c != base_summary {
            classify_parts.push(c.clone());
        }
    }
    for s in &summary_fields {
        if *s != base_summary {
            classify_parts.push(s.clone());
        }
    }
    for hint in &raw_input_hints {
        classify_parts.push(hint.clone());
    }
    if !unique_paths.is_empty() {
        classify_parts.push(unique_paths.join(" "));
    }
    if !unique_cwds.is_empty() {
        classify_parts.push(unique_cwds.join(" "));
    }
    let classify_text = classify_parts.join(" ");
    let action = classify_approval_action(&tool_kind, &classify_text);

    let mut summary_parts: Vec<String> = vec![base_summary.clone()];
    if kind_strings.len() > 1 {
        summary_parts.push(format!("kinds: {}", kind_strings.join(", ")));
    }
    for t in &titles {
        if !summary_parts.contains(t) {
            summary_parts.push(t.clone());
        }
    }
    for r in &reasons {
        if !summary_parts.contains(r) {
            summary_parts.push(r.clone());
        }
    }
    for s in &summary_fields {
        if !summary_parts.contains(s) {
            summary_parts.push(s.clone());
        }
    }
    for c in &unique_commands {
        if base_summary != *c {
            summary_parts.push(format!("command: `{c}`"));
        }
    }
    if !unique_paths.is_empty() {
        let joined_paths = unique_paths.join(", ");
        if base_summary != joined_paths {
            let non_exact_paths: Vec<&str> = unique_paths
                .iter()
                .map(String::as_str)
                .filter(|p| base_summary != *p)
                .collect();
            if !non_exact_paths.is_empty() {
                summary_parts.push(format!("paths: {}", non_exact_paths.join(", ")));
            }
        }
    }
    if !unique_cwds.is_empty() {
        summary_parts.push(format!("cwd: {}", unique_cwds.join(", ")));
    }
    let raw_summary = summary_parts.join(" | ");
    let safe_summary = sanitize_provider_text(&raw_summary, secrets);
    (tool_kind, action, safe_summary)
}

const ALLOWED_COMMS_ROOM_MCP_TOOLS: &[&str] = &[
    "list_reachable_agents",
    "post_room_message",
    "invite_to_room",
    "escalate_to_owner",
    "close_agent_room",
    "ask_question",
];

/// Exact allowlist of real MCP tools registered by `crates/dispatch-mcp/src/server.rs`
/// for non-`PlanReadOnly` `/chat` turns.
const ALLOWED_DISPATCH_CHAT_MCP_TOOLS: &[&str] = &[
    "dispatch_status",
    "dispatch_get_task_context",
    "dispatch_report_progress",
    "dispatch_ask_question",
    "dispatch_consult_agent",
    "dispatch_create_child_ticket",
    "dispatch_upload_artifact",
    "dispatch_report_pr",
    "list_reachable_agents",
    "open_agent_room",
    "post_room_message",
    "invite_to_room",
    "escalate_to_owner",
    "close_agent_room",
    "ask_question",
];

fn comms_room_scoped_bridge_room_id(bridge: &McpBridgeConfig) -> Option<&str> {
    if !bridge.comms_room_scoped {
        return None;
    }
    bridge
        .extra_env
        .get("DISPATCH_COMMS_ROOM_ID")
        .map(String::as_str)
        .map(str::trim)
        .filter(|rid| RoomId::new(*rid).is_ok())
}

fn parse_verified_dispatch_mcp_tool_name(
    raw: &str,
    allowed_tools: &[&'static str],
) -> Option<&'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let normalized = trimmed.to_ascii_lowercase();
    let after_label = normalized
        .strip_prefix("mcp tool:")
        .or_else(|| normalized.strip_prefix("mcp tool "))
        .or_else(|| normalized.strip_prefix("mcp_tool "))
        .or_else(|| normalized.strip_prefix("mcp: "))
        .map(str::trim_start)
        .unwrap_or(normalized.as_str());
    let candidate = if let Some((left, right)) = after_label.split_once(": ") {
        let left_trimmed = left.trim();
        let right_trimmed = right.trim();
        if let Some(left_tool) = left_trimmed.strip_prefix("dispatch-") {
            if left_tool == right_trimmed {
                right_trimmed
            } else {
                return None;
            }
        } else if left_trimmed == "dispatch" {
            right_trimmed
        } else {
            return None;
        }
    } else {
        after_label
            .strip_prefix("mcp__dispatch__")
            .or_else(|| after_label.strip_prefix("mcp_dispatch_"))
            .or_else(|| after_label.strip_prefix("dispatch__"))
            .or_else(|| after_label.strip_prefix("dispatch-"))
            .or_else(|| after_label.strip_prefix("dispatch:").map(str::trim_start))
            .or_else(|| after_label.strip_prefix("dispatch/"))
            .or_else(|| after_label.strip_prefix("dispatch."))
            .or_else(|| after_label.strip_prefix("mcp:dispatch:"))
            .or_else(|| after_label.strip_prefix("mcp/dispatch/"))
            .unwrap_or(after_label)
    };
    allowed_tools
        .iter()
        .copied()
        .find(|allowed| *allowed == candidate)
}

fn parse_verified_comms_room_mcp_tool_name(raw: &str) -> Option<&'static str> {
    parse_verified_dispatch_mcp_tool_name(raw, ALLOWED_COMMS_ROOM_MCP_TOOLS)
}

fn has_interior_sep(s: &str, sep: char) -> bool {
    s.match_indices(sep)
        .any(|(idx, _)| idx > 0 && idx + sep.len_utf8() < s.len())
}

fn is_conflicting_dispatch_tool_ident(ident: &str) -> bool {
    const CONFLICTING_DISPATCH_TOOLS: &[&str] = &[
        "open_agent_room",
        "get_task_context",
        "create_child_ticket",
        "report_progress",
        "ask_owner_question",
        "consult_agent",
        "request_consultation",
        "upload_artifact",
        "report_pr",
    ];
    ident.starts_with("dispatch_")
        || ident.starts_with("mcp__")
        || ident.starts_with("mcp_dispatch_")
        || CONFLICTING_DISPATCH_TOOLS.contains(&ident)
}

fn has_camel_case_boundary(ident: &str) -> bool {
    let bytes = ident.as_bytes();
    for i in 1..bytes.len() {
        let prev = bytes[i - 1];
        let curr = bytes[i];
        if prev.is_ascii_lowercase() && curr.is_ascii_uppercase() {
            return true;
        }
        if prev.is_ascii_uppercase()
            && curr.is_ascii_uppercase()
            && i + 1 < bytes.len()
            && bytes[i + 1].is_ascii_lowercase()
            && !(i + 2 == bytes.len() && bytes[i + 1] == b's')
        {
            return true;
        }
    }
    false
}

fn split_camel_case_words_lowercase(ident: &str) -> Vec<String> {
    let bytes = ident.as_bytes();
    if bytes.is_empty() {
        return Vec::new();
    }
    let mut words = Vec::new();
    let mut start = 0usize;
    for i in 1..bytes.len() {
        let prev = bytes[i - 1];
        let curr = bytes[i];
        let is_boundary = (prev.is_ascii_lowercase() && curr.is_ascii_uppercase())
            || (prev.is_ascii_uppercase()
                && curr.is_ascii_uppercase()
                && i + 1 < bytes.len()
                && bytes[i + 1].is_ascii_lowercase()
                && !(i + 2 == bytes.len() && bytes[i + 1] == b's'));
        if is_boundary {
            words.push(ident[start..i].to_ascii_lowercase());
            start = i;
        }
    }
    words.push(ident[start..].to_ascii_lowercase());
    words
}

fn is_canonical_comms_arg_id(value: &str, prefix: &str) -> bool {
    let Some(suffix) = value.strip_prefix(prefix) else {
        return false;
    };
    !suffix.is_empty()
        && suffix
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn collect_verified_comms_room_arg_values<'a>(
    matched_tool: &str,
    raw_input_objs: &'a [Value],
    expected_room_id: Option<&'a str>,
) -> Vec<&'a str> {
    let allows_room_id = matches!(
        matched_tool,
        "post_room_message"
            | "invite_to_room"
            | "escalate_to_owner"
            | "close_agent_room"
            | "ask_question"
    );
    let allows_agent_id = matched_tool == "invite_to_room";
    let allows_mentioned_agent_ids = matched_tool == "post_room_message";

    let expected_room_id = expected_room_id
        .map(str::trim)
        .filter(|rid| !rid.is_empty());

    let mut values = Vec::new();
    let mut saw_raw_room_id = false;
    let mut raw_room_id_mismatch = false;

    for obj in raw_input_objs {
        let Some(map) = obj.as_object() else {
            continue;
        };
        if allows_room_id
            && let Some(room_id_val) = map.get("room_id")
            && !room_id_val.is_null()
        {
            saw_raw_room_id = true;
            match room_id_val.as_str() {
                Some(room_id)
                    if expected_room_id.is_none_or(|expected| room_id == expected)
                        && RoomId::new(room_id).is_ok()
                        && is_canonical_comms_arg_id(room_id, "room_") =>
                {
                    if !values.contains(&room_id) {
                        values.push(room_id);
                    }
                }
                _ => {
                    raw_room_id_mismatch = true;
                }
            }
        }
        if allows_agent_id
            && let Some(agent_id) = map.get("agent_id").and_then(Value::as_str)
            && AgentId::new(agent_id).is_ok()
            && is_canonical_comms_arg_id(agent_id, "agent_")
            && !values.contains(&agent_id)
        {
            values.push(agent_id);
        }
        if allows_mentioned_agent_ids
            && let Some(mentioned) = map.get("mentioned_agent_ids").and_then(Value::as_array)
        {
            for item in mentioned {
                if let Some(agent_id) = item.as_str()
                    && AgentId::new(agent_id).is_ok()
                    && is_canonical_comms_arg_id(agent_id, "agent_")
                    && !values.contains(&agent_id)
                {
                    values.push(agent_id);
                }
            }
        }
    }

    if allows_room_id
        && !saw_raw_room_id
        && !raw_room_id_mismatch
        && let Some(expected) = expected_room_id
        && RoomId::new(expected).is_ok()
        && is_canonical_comms_arg_id(expected, "room_")
        && !values.contains(&expected)
    {
        values.push(expected);
    }

    values
}

fn collect_verified_dispatch_chat_arg_values<'a>(
    matched_tool: &str,
    raw_input_objs: &'a [Value],
) -> Vec<&'a str> {
    let allows_room_id = matches!(
        matched_tool,
        "post_room_message"
            | "invite_to_room"
            | "escalate_to_owner"
            | "close_agent_room"
            | "ask_question"
    );
    let allows_agent_id = matched_tool == "invite_to_room";
    let allows_target_agent_id = matched_tool == "dispatch_consult_agent";
    let allows_assigned_agent_id = matched_tool == "dispatch_create_child_ticket";
    let allows_mentioned_agent_ids =
        matches!(matched_tool, "post_room_message" | "open_agent_room");
    let allows_participant_agent_ids = matched_tool == "open_agent_room";
    let allows_ticket_id = matches!(
        matched_tool,
        "dispatch_get_task_context"
            | "dispatch_report_progress"
            | "dispatch_ask_question"
            | "dispatch_consult_agent"
            | "dispatch_create_child_ticket"
            | "dispatch_upload_artifact"
            | "dispatch_report_pr"
            | "open_agent_room"
    );
    let allows_product_id = matched_tool == "open_agent_room";
    let allows_project_id = matched_tool == "open_agent_room";
    let allows_parent_chat_session_id = matched_tool == "open_agent_room";
    let allows_chat_session_id = matched_tool == "ask_question";

    let mut values = Vec::new();
    let mut push_unique = |val: &'a str| {
        if !values.contains(&val) {
            values.push(val);
        }
    };

    for obj in raw_input_objs {
        let Some(map) = obj.as_object() else {
            continue;
        };
        if allows_room_id
            && let Some(room_id) = map.get("room_id").and_then(Value::as_str)
            && RoomId::new(room_id).is_ok()
            && is_canonical_comms_arg_id(room_id, "room_")
        {
            push_unique(room_id);
        }
        if allows_agent_id
            && let Some(agent_id) = map.get("agent_id").and_then(Value::as_str)
            && AgentId::new(agent_id).is_ok()
            && is_canonical_comms_arg_id(agent_id, "agent_")
        {
            push_unique(agent_id);
        }
        if allows_target_agent_id
            && let Some(agent_id) = map.get("target_agent_id").and_then(Value::as_str)
            && AgentId::new(agent_id).is_ok()
            && is_canonical_comms_arg_id(agent_id, "agent_")
        {
            push_unique(agent_id);
        }
        if allows_assigned_agent_id
            && let Some(agent_id) = map.get("assigned_agent_id").and_then(Value::as_str)
            && AgentId::new(agent_id).is_ok()
            && is_canonical_comms_arg_id(agent_id, "agent_")
        {
            push_unique(agent_id);
        }
        if allows_mentioned_agent_ids
            && let Some(mentioned) = map.get("mentioned_agent_ids").and_then(Value::as_array)
        {
            for item in mentioned {
                if let Some(agent_id) = item.as_str()
                    && AgentId::new(agent_id).is_ok()
                    && is_canonical_comms_arg_id(agent_id, "agent_")
                {
                    push_unique(agent_id);
                }
            }
        }
        if allows_participant_agent_ids
            && let Some(participants) = map.get("participant_agent_ids").and_then(Value::as_array)
        {
            for item in participants {
                if let Some(agent_id) = item.as_str()
                    && AgentId::new(agent_id).is_ok()
                    && is_canonical_comms_arg_id(agent_id, "agent_")
                {
                    push_unique(agent_id);
                }
            }
        }
        if allows_ticket_id
            && let Some(ticket_id) = map.get("ticket_id").and_then(Value::as_str)
            && TicketId::new(ticket_id).is_ok()
            && is_canonical_comms_arg_id(ticket_id, "ticket_")
        {
            push_unique(ticket_id);
        }
        if allows_product_id
            && let Some(product_id) = map.get("product_id").and_then(Value::as_str)
            && ProductId::new(product_id).is_ok()
            && is_canonical_comms_arg_id(product_id, "prod_")
        {
            push_unique(product_id);
        }
        if allows_project_id
            && let Some(project_id) = map.get("project_id").and_then(Value::as_str)
            && ProjectId::new(project_id).is_ok()
            && is_canonical_comms_arg_id(project_id, "proj_")
        {
            push_unique(project_id);
        }
        if allows_parent_chat_session_id
            && let Some(chat_id) = map.get("parent_chat_session_id").and_then(Value::as_str)
            && ChatSessionId::new(chat_id).is_ok()
            && is_canonical_comms_arg_id(chat_id, "chat_")
        {
            push_unique(chat_id);
        }
        if allows_chat_session_id
            && let Some(chat_id) = map.get("chat_session_id").and_then(Value::as_str)
            && ChatSessionId::new(chat_id).is_ok()
            && is_canonical_comms_arg_id(chat_id, "chat_")
        {
            push_unique(chat_id);
        }
    }

    values
}

/// Returns `true` when a non-empty `toolCall.title` conflicts with an already-verified structured
/// Dispatch MCP tool identifier (`matched_tool`).
///
/// Human-readable labels and Dispatch MCP descriptions (including an explicit allowlist of
/// recognized Dispatch MCP `snake_case` parameter/status names, exact canonical lowercase ID
/// argument values scoped to `matched_tool`'s parameters, literal `room_*` schema globs, and label
/// prefixes like `"Dispatch: Post message to room"`) are allowed, while titles that identify a
/// different tool (single-token non-matching identifiers, other Dispatch tools, any unrecognized
/// `_`-containing identifier outside `allowed_arg_values`, any camelCase/PascalCase identifier,
/// `mcp__*` / non-`dispatch` namespaced tools, interior namespace/path separators like `/bin/bash`,
/// `Edit/Write`, `github:delete`, or shell/filesystem/edit keywords) are rejected fail-closed.
fn title_conflicts_with_dispatch_mcp_tool(
    title: &str,
    matched_tool: &str,
    allowed_tools: &[&'static str],
    allowed_snake_identifiers: &[&str],
    allowed_slash_tokens: &[&str],
    allowed_arg_values: &[&str],
) -> bool {
    let trimmed = title.trim();
    if trimmed.is_empty() {
        return false;
    }
    if let Some(parsed) = parse_verified_dispatch_mcp_tool_name(trimmed, allowed_tools) {
        return parsed != matched_tool;
    }
    // Any single-token title (no whitespace) that did not parse as `matched_tool` is treated as
    // a conflicting tool identifier (e.g., "open_agent_room", "mcp__dispatch__open_agent_room",
    // "Bash", "Edit", "dispatch:foo").
    if !trimmed.chars().any(char::is_whitespace) {
        return true;
    }

    const FORBIDDEN_TITLE_TOOL_KEYWORDS: &[&str] = &[
        "bash",
        "sh",
        "zsh",
        "shell",
        "terminal",
        "exec",
        "execute",
        "powershell",
        "cmd",
        "edit",
        "write",
        "delete",
        "patch",
        "curl",
        "wget",
        "sudo",
        "rm",
        "filesystem",
    ];
    const NAMESPACED_TOOL_PREFIXES: &[&str] = &[
        "mcp__",
        "mcp_dispatch_",
        "mcp:",
        "mcp/",
        "dispatch__",
        "dispatch:",
        "dispatch/",
        "dispatch.",
    ];
    let is_wrapper = |c: char| {
        matches!(
            c,
            '`' | '\'' | '"' | '(' | ')' | '[' | ']' | '{' | '}' | ',' | ';' | '!' | '?'
        )
    };

    for raw_token in trimmed.split_whitespace() {
        let cleaned = raw_token.trim_matches(is_wrapper);
        if cleaned.is_empty() {
            continue;
        }
        let raw_token_core = cleaned
            .trim_end_matches([':', '.'])
            .trim_matches(is_wrapper);
        if raw_token_core.is_empty() {
            continue;
        }
        let token_core = raw_token_core.to_ascii_lowercase();
        if let Some(parsed) = parse_verified_dispatch_mcp_tool_name(&token_core, allowed_tools) {
            if parsed != matched_tool {
                return true;
            }
            continue;
        }
        if NAMESPACED_TOOL_PREFIXES.iter().any(|prefix| {
            token_core
                .strip_prefix(prefix)
                .is_some_and(|rest| !rest.is_empty())
        }) {
            return true;
        }
        // Permit exact prose slash tokens from Dispatch's own MCP tool descriptions (e.g.
        // `"stop/hold"` on `dispatch_get_task_context`, `"stop/hold/checkpoint"` on
        // `dispatch_report_progress`) without weakening general interior-slash rejection.
        if allowed_slash_tokens.contains(&token_core.as_str()) {
            continue;
        }
        // Reject interior namespace/path separators (`:` or `/` with non-empty left and right
        // segments, e.g. `/bin/bash`, `Edit/Write`, `github:delete`, `other:post_room_message`)
        // and double-underscore MCP separators (`other__post_room_message`), while allowing
        // trailing label colons (`"Dispatch:"`) and standalone `"/"` (`"lead / executive"`).
        if has_interior_sep(&token_core, ':')
            || has_interior_sep(&token_core, '/')
            || token_core.contains("__")
        {
            return true;
        }
        // Reject non-dispatch dot-namespaced or hyphen-namespaced tool identifiers (e.g.
        // `other.post_room_message`, `other-post_room_message`, `dispatch-run_command`,
        // `github.create_issue`), since valid `dispatch.<tool>` and `dispatch-<tool>` tokens
        // already matched above.
        if has_interior_sep(&token_core, '.')
            && token_core.split('.').skip(1).any(|seg| {
                parse_verified_dispatch_mcp_tool_name(seg, allowed_tools).is_some()
                    || is_conflicting_dispatch_tool_ident(seg)
                    || seg.contains('_')
            })
        {
            return true;
        }
        if has_interior_sep(&token_core, '-')
            && token_core.split('-').skip(1).any(|seg| {
                parse_verified_dispatch_mcp_tool_name(seg, allowed_tools).is_some()
                    || is_conflicting_dispatch_tool_ident(seg)
                    || seg.contains('_')
            })
        {
            return true;
        }
        // Permit literal `room_*` schema glob text (e.g. "Communication room identifier (room_*)").
        if token_core == "room_*" {
            continue;
        }

        // Split on non-alphanumeric separators (preserving `_` and original case for identifier
        // and camelCase matching) so separator-joined forbidden keywords (`shell-exec`, `'bash':`),
        // conflicting Dispatch tool identifiers (`open_agent_room`, `dispatch_report_pr`), and
        // camelCase/PascalCase tool identifiers (`runCommand`, `writeFile`, `execShell`) cannot
        // slip through.
        for raw_ident in raw_token_core.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')) {
            if raw_ident.is_empty() {
                continue;
            }
            let ident = raw_ident.to_ascii_lowercase();
            if let Some(parsed) = parse_verified_dispatch_mcp_tool_name(&ident, allowed_tools) {
                if parsed != matched_tool {
                    return true;
                }
                continue;
            }
            if is_conflicting_dispatch_tool_ident(&ident) {
                return true;
            }
            if raw_ident.split('_').any(|segment| {
                let lower_segment = segment.to_ascii_lowercase();
                FORBIDDEN_TITLE_TOOL_KEYWORDS.contains(&lower_segment.as_str())
                    || split_camel_case_words_lowercase(segment)
                        .iter()
                        .any(|word| FORBIDDEN_TITLE_TOOL_KEYWORDS.contains(&word.as_str()))
            }) {
                return true;
            }
            let is_exact_allowed_arg = allowed_arg_values.contains(&raw_ident);
            if ident.contains('_')
                && !allowed_snake_identifiers.contains(&ident.as_str())
                && !is_exact_allowed_arg
            {
                return true;
            }
            if has_camel_case_boundary(raw_ident) {
                return true;
            }
        }
    }
    false
}

fn title_conflicts_with_comms_room_tool(
    title: &str,
    matched_tool: &str,
    allowed_arg_values: &[&str],
) -> bool {
    const ALLOWED_COMMS_TITLE_SNAKE_IDENTIFIERS: &[&str] = &[
        "room_id",
        "mentioned_agent_ids",
        "needs_owner_input",
        "agent_id",
        "turn_id",
        "turn_count",
        "turn_limit",
        "pause_reason",
        "recommended_option",
        "comms_room_id",
        "chat_session_id",
        "multi_select",
        "allow_custom",
        "question_id",
        "awaiting_owner_answer",
        "source_kind",
        "comms_room_title",
    ];
    title_conflicts_with_dispatch_mcp_tool(
        title,
        matched_tool,
        ALLOWED_COMMS_ROOM_MCP_TOOLS,
        ALLOWED_COMMS_TITLE_SNAKE_IDENTIFIERS,
        &[],
        allowed_arg_values,
    )
}

fn title_conflicts_with_dispatch_chat_tool(
    title: &str,
    matched_tool: &str,
    allowed_arg_values: &[&str],
) -> bool {
    const ALLOWED_DISPATCH_CHAT_TITLE_SNAKE_IDENTIFIERS: &[&str] = &[
        "room_id",
        "mentioned_agent_ids",
        "needs_owner_input",
        "agent_id",
        "turn_id",
        "turn_count",
        "turn_limit",
        "pause_reason",
        "recommended_option",
        "comms_room_id",
        "chat_session_id",
        "multi_select",
        "allow_custom",
        "question_id",
        "awaiting_owner_answer",
        "source_kind",
        "comms_room_title",
        "participant_agent_ids",
        "initial_message",
        "parent_chat_session_id",
        "product_id",
        "project_id",
        "ticket_id",
        "execution_id",
        "target_agent_id",
        "assigned_agent_id",
        "required_actions",
        "elapsed_secs_delta",
        "percent_complete",
        "idempotency_key",
        "non_code",
        "verbose_log",
        "content_type",
        "pr_number",
        "head_sha",
        "base_branch",
        "pr_url",
    ];
    let allowed_slash_tokens: &[&str] = match matched_tool {
        "dispatch_get_task_context" => &["stop/hold"],
        "dispatch_report_progress" => &["stop/hold/checkpoint"],
        _ => &[],
    };
    title_conflicts_with_dispatch_mcp_tool(
        title,
        matched_tool,
        ALLOWED_DISPATCH_CHAT_MCP_TOOLS,
        ALLOWED_DISPATCH_CHAT_TITLE_SNAKE_IDENTIFIERS,
        allowed_slash_tokens,
        allowed_arg_values,
    )
}

fn is_verified_dispatch_mcp_permission_request_inner(
    params: &Value,
    allowed_tools: &[&'static str],
    expected_room_id: Option<&str>,
    comms_room_only: bool,
    runtime_kind: RuntimeKind,
) -> bool {
    if contains_whitespace_padded_key(params) {
        return false;
    }
    let Some(params_obj) = params.as_object() else {
        return false;
    };
    let Some(tool_call_val) = params_obj.get("toolCall") else {
        return false;
    };
    let Some(tool_call) = tool_call_val.as_object() else {
        return false;
    };

    let antigravity_mcp_title_tool =
        tool_call
            .get("title")
            .and_then(Value::as_str)
            .and_then(|title| {
                let trimmed = title.trim();
                let starts_with_mcp_tool = trimmed
                    .get(.."mcp tool ".len())
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("mcp tool "));
                starts_with_mcp_tool
                    .then(|| parse_verified_dispatch_mcp_tool_name(trimmed, allowed_tools))
                    .flatten()
            });

    let is_antigravity_call_mcp_tool = runtime_kind == RuntimeKind::Antigravity
        && tool_call
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .is_some_and(|name| name.eq_ignore_ascii_case("call_mcp_tool"));

    if is_antigravity_call_mcp_tool && antigravity_mcp_title_tool.is_none() {
        return false;
    }

    // Antigravity ACP emits `kind: "execute"` for MCP tool calls alongside either a structured
    // direct `name` (e.g. `mcp_dispatch_<tool>` or `<tool>`) or its `call_mcp_tool` wrapper
    // (`name: "call_mcp_tool"` with verified `ServerName`/`ToolName`/`Arguments`) plus an
    // `"MCP Tool <tool>"` title. Permit `"execute"` ONLY when the runtime is Antigravity AND
    // `title` (prefixed with `"MCP Tool "`) and the structured tool identifier resolve to the exact
    // same allowlisted Dispatch MCP tool.
    let allow_execute_kind = runtime_kind == RuntimeKind::Antigravity
        && if is_antigravity_call_mcp_tool {
            antigravity_mcp_title_tool.is_some()
        } else {
            antigravity_mcp_title_tool
                .zip(
                    tool_call
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|name| !name.is_empty())
                        .and_then(|name| {
                            parse_verified_dispatch_mcp_tool_name(name, allowed_tools)
                        }),
                )
                .is_some_and(|(title_tool, name_tool)| title_tool == name_tool)
        };

    for container in [params_obj, tool_call] {
        if let Some(kind_val) = container.get("kind")
            && !kind_val.is_null()
        {
            let Some(kind_str) = kind_val.as_str() else {
                return false;
            };
            let normalized_kind = kind_str.trim().to_ascii_lowercase();
            let is_allowed_kind = matches!(
                normalized_kind.as_str(),
                "" | "other" | "mcp" | "tool" | "mcp_tool"
            ) || (normalized_kind == "execute" && allow_execute_kind);
            if !is_allowed_kind {
                return false;
            }
        }
    }

    for container in [params_obj, tool_call] {
        for server_key in [
            "ServerName",
            "serverName",
            "server",
            "mcpServer",
            "server_name",
            "mcp_server",
        ] {
            if let Some(val) = container.get(server_key)
                && !val.is_null()
            {
                let Some(server_str) = val.as_str() else {
                    return false;
                };
                if !server_str.trim().eq_ignore_ascii_case("dispatch") {
                    return false;
                }
            }
        }
    }

    let mut paths = Vec::new();
    let mut cwds = Vec::new();
    if collect_acp_target_paths_and_cwds("", params, &mut paths, &mut cwds).is_err() {
        return false;
    }
    if !paths.is_empty() || !cwds.is_empty() {
        return false;
    }

    let mut input_objs: Vec<Value> = Vec::new();
    for container in [tool_call, params_obj] {
        for input_key in ["rawInput", "input", "args"] {
            if let Some(raw_input) = container.get(input_key)
                && !raw_input.is_null()
            {
                let valid_raw_input_shape = raw_input.is_object()
                    || raw_input.as_str().is_some_and(|s| {
                        serde_json::from_str::<Value>(s)
                            .map(|v| v.is_object())
                            .unwrap_or(false)
                    });
                if !valid_raw_input_shape {
                    return false;
                }
            }

            let (objs, input_err) = normalize_acp_raw_input_objects(container.get(input_key));
            if input_err || objs.iter().any(contains_whitespace_padded_key) {
                return false;
            }
            input_objs.extend(objs);
        }
    }

    for input_obj in &input_objs {
        if collect_acp_target_paths_and_cwds("", input_obj, &mut paths, &mut cwds).is_err() {
            return false;
        }
        if !paths.is_empty() || !cwds.is_empty() {
            return false;
        }
    }

    let mut matched_tool: Option<&'static str> = None;
    let mut nested_arg_objs: Vec<Value> = Vec::new();

    if is_antigravity_call_mcp_tool {
        if input_objs.is_empty() {
            return false;
        }
        let Some(title_tool) = antigravity_mcp_title_tool else {
            return false;
        };

        let mut wrapper_tool: Option<&'static str> = None;
        for wrapper_val in &input_objs {
            let Some(wrapper_map) = wrapper_val.as_object() else {
                return false;
            };

            const ALLOWED_WRAPPER_KEYS: &[&str] = &[
                "ServerName",
                "serverName",
                "server_name",
                "server",
                "ToolName",
                "toolName",
                "tool_name",
                "tool",
                "Arguments",
                "arguments",
                "input",
            ];
            if wrapper_map
                .keys()
                .any(|k| !ALLOWED_WRAPPER_KEYS.contains(&k.as_str()))
            {
                return false;
            }

            let mut found_server = false;
            for server_key in ["ServerName", "serverName", "server_name", "server"] {
                if let Some(val) = wrapper_map.get(server_key) {
                    let Some(server_str) = val.as_str() else {
                        return false;
                    };
                    if !server_str.trim().eq_ignore_ascii_case("dispatch") {
                        return false;
                    }
                    found_server = true;
                }
            }
            if !found_server {
                return false;
            }

            let mut found_tool = false;
            for tool_key in ["ToolName", "toolName", "tool_name", "tool"] {
                if let Some(val) = wrapper_map.get(tool_key) {
                    let Some(tool_str) = val.as_str() else {
                        return false;
                    };
                    let trimmed = tool_str.trim();
                    if trimmed.is_empty() {
                        return false;
                    }
                    let Some(parsed) =
                        parse_verified_dispatch_mcp_tool_name(trimmed, allowed_tools)
                    else {
                        return false;
                    };
                    match wrapper_tool {
                        None => wrapper_tool = Some(parsed),
                        Some(prev) if prev == parsed => {}
                        Some(_) => return false,
                    }
                    found_tool = true;
                }
            }
            if !found_tool {
                return false;
            }

            for args_key in ["Arguments", "arguments", "input"] {
                if let Some(nested_val) = wrapper_map.get(args_key)
                    && !nested_val.is_null()
                {
                    let valid_nested_shape = nested_val.is_object()
                        || nested_val.as_str().is_some_and(|s| {
                            serde_json::from_str::<Value>(s)
                                .map(|v| v.is_object())
                                .unwrap_or(false)
                        });
                    if !valid_nested_shape {
                        return false;
                    }
                    let (objs, nested_err) = normalize_acp_raw_input_objects(Some(nested_val));
                    if nested_err || objs.iter().any(contains_whitespace_padded_key) {
                        return false;
                    }
                    for nested_obj in &objs {
                        let mut nested_paths = Vec::new();
                        let mut nested_cwds = Vec::new();
                        if collect_acp_target_paths_and_cwds(
                            "",
                            nested_obj,
                            &mut nested_paths,
                            &mut nested_cwds,
                        )
                        .is_err()
                        {
                            return false;
                        }
                        if !nested_paths.is_empty() || !nested_cwds.is_empty() {
                            return false;
                        }
                    }
                    nested_arg_objs.extend(objs);
                }
            }
        }

        if wrapper_tool != Some(title_tool) {
            return false;
        }
        matched_tool = wrapper_tool;
    }

    for container in std::iter::once(params)
        .chain(std::iter::once(tool_call_val))
        .chain(input_objs.iter())
        .chain(nested_arg_objs.iter())
    {
        if let Some(map) = container.as_object() {
            for (k, v) in map {
                if matches!(
                    k.to_ascii_lowercase().as_str(),
                    "command"
                        | "cmd"
                        | "commandline"
                        | "command_line"
                        | "parsedcmd"
                        | "parsed_cmd"
                        | "shell"
                        | "script"
                        | "argv"
                        | "locations"
                        | "changes"
                ) {
                    let is_empty_collection = matches!(v, Value::Null)
                        || v.as_array().is_some_and(Vec::is_empty)
                        || v.as_object().is_some_and(serde_json::Map::is_empty);
                    if !is_empty_collection {
                        return false;
                    }
                }
            }
        }
    }

    let mut check_ident = |val: Option<&Value>| -> bool {
        let Some(v) = val else {
            return true;
        };
        if v.is_null() {
            return true;
        }
        let Some(s) = v.as_str() else {
            return false;
        };
        if s.trim().is_empty() {
            return true;
        }
        let Some(parsed) = parse_verified_dispatch_mcp_tool_name(s, allowed_tools) else {
            return false;
        };
        match matched_tool {
            None => {
                matched_tool = Some(parsed);
                true
            }
            Some(prev) => prev == parsed,
        }
    };

    for key in ["toolName", "name", "tool"] {
        if is_antigravity_call_mcp_tool && key == "name" {
            continue;
        }
        if !check_ident(tool_call.get(key)) {
            return false;
        }
    }
    for key in ["toolName", "name", "tool"] {
        if !check_ident(params_obj.get(key)) {
            return false;
        }
    }
    drop(check_ident);

    let normalized_expected_room_id = expected_room_id
        .map(str::trim)
        .filter(|rid| !rid.is_empty());
    if let Some(expected_rid) = normalized_expected_room_id {
        for obj in input_objs.iter().chain(nested_arg_objs.iter()) {
            if let Some(room_id_val) = obj.as_object().and_then(|map| map.get("room_id"))
                && !room_id_val.is_null()
                && room_id_val.as_str() != Some(expected_rid)
            {
                return false;
            }
        }
    }

    if let Some(title_val) = tool_call.get("title")
        && !title_val.is_null()
    {
        let Some(title_str) = title_val.as_str() else {
            return false;
        };
        if !title_str.trim().is_empty() {
            match matched_tool {
                Some(structured_tool) => {
                    let arg_objs_slice: &[Value] = if is_antigravity_call_mcp_tool {
                        &nested_arg_objs
                    } else {
                        &input_objs
                    };
                    let conflicts = if comms_room_only {
                        let allowed_arg_values = collect_verified_comms_room_arg_values(
                            structured_tool,
                            arg_objs_slice,
                            normalized_expected_room_id,
                        );
                        title_conflicts_with_comms_room_tool(
                            title_str,
                            structured_tool,
                            &allowed_arg_values,
                        )
                    } else {
                        let allowed_arg_values = collect_verified_dispatch_chat_arg_values(
                            structured_tool,
                            arg_objs_slice,
                        );
                        title_conflicts_with_dispatch_chat_tool(
                            title_str,
                            structured_tool,
                            &allowed_arg_values,
                        )
                    };
                    if conflicts {
                        return false;
                    }
                }
                None => {
                    let Some(parsed) =
                        parse_verified_dispatch_mcp_tool_name(title_str, allowed_tools)
                    else {
                        return false;
                    };
                    matched_tool = Some(parsed);
                }
            }
        }
    }

    matched_tool.is_some()
}

/// Fail-closed verifier for ACP `session/request_permission` requests during a room-scoped
/// `PlanReadOnly` comms turn (`effective_mcp_bridge.comms_room_scoped == true`).
///
/// Permits ONLY verified Dispatch room MCP tools (`list_reachable_agents`, `post_room_message`,
/// `invite_to_room`, `escalate_to_owner`, `close_agent_room`). Strictly rejects `open_agent_room`,
/// filesystem, terminal, command, edit, write, read, non-`dispatch` MCP servers, whitespace-padded
/// keys, non-object rawInput/args, or any unknown/ambiguous request.
fn is_verified_comms_room_mcp_permission_request_for_runtime(
    params: &Value,
    expected_room_id: Option<&str>,
    runtime_kind: RuntimeKind,
) -> bool {
    is_verified_dispatch_mcp_permission_request_inner(
        params,
        ALLOWED_COMMS_ROOM_MCP_TOOLS,
        expected_room_id,
        true,
        runtime_kind,
    )
}

#[cfg(test)]
fn is_verified_comms_room_mcp_permission_request(
    params: &Value,
    expected_room_id: Option<&str>,
) -> bool {
    is_verified_comms_room_mcp_permission_request_for_runtime(
        params,
        expected_room_id,
        RuntimeKind::CursorCloud,
    )
}

/// Fail-closed verifier for ACP `session/request_permission` requests during non-`PlanReadOnly`
/// `/chat` turns with an attached Dispatch MCP bridge.
///
/// Permits ONLY verified Dispatch MCP tools registered in `crates/dispatch-mcp/src/server.rs`.
/// Strictly rejects non-MCP/privileged `kind` values, non-`dispatch` MCP servers, whitespace-padded
/// keys, filesystem/command fields, non-object `rawInput`/`args`, mismatched identifiers,
/// conflicting titles, or any unknown/ambiguous request.
fn is_verified_dispatch_chat_mcp_permission_request_for_runtime(
    params: &Value,
    runtime_kind: RuntimeKind,
) -> bool {
    is_verified_dispatch_mcp_permission_request_inner(
        params,
        ALLOWED_DISPATCH_CHAT_MCP_TOOLS,
        None,
        false,
        runtime_kind,
    )
}

#[cfg(test)]
fn is_verified_dispatch_chat_mcp_permission_request(params: &Value) -> bool {
    is_verified_dispatch_chat_mcp_permission_request_for_runtime(params, RuntimeKind::CursorCloud)
}

/// Explicitly disallowed shell/interpreter/network/mutation commands (in addition to the strict
/// read-only command allowlist below).
const FORBIDDEN_READ_ONLY_SHELL_COMMANDS: &[&str] = &[
    "eval", "exec", "cd", "sh", "bash", "zsh", "dash", "fish", "python", "python3", "node", "perl",
    "ruby", "jq", "sed", "awk", "xargs", "env", "printenv", "set", "export", "curl", "wget", "ssh",
    "scp", "rsync", "chmod", "chown", "rm", "mv", "cp", "touch", "mkdir", "tee", "dd", "sudo",
    "su",
];

/// Positive allowlist of native ACP read/search tool names when `toolCall.name` / `toolName` is
/// explicitly populated on a `read` or `search` permission request.
const ALLOWED_NATIVE_READ_SEARCH_TOOL_NAMES: &[&str] = &[
    "read",
    "read_file",
    "view_file",
    "view_file_outline",
    "view_code_item",
    "get_file",
    "open_file",
    "cat",
    "list_dir",
    "list_directory",
    "ls",
    "glob",
    "find_by_name",
    "find_files",
    "search",
    "grep",
    "grep_search",
    "ripgrep",
    "rg",
    "codebase_search",
    "search_files",
    "file_search",
    "text_search",
    "find",
];

/// Positive allowlist of native ACP command-execution tool names when `toolCall.name` / `toolName`
/// is explicitly populated on an `execute` / `terminal` permission request.
const ALLOWED_NATIVE_EXECUTE_TOOL_NAMES: &[&str] = &[
    "execute",
    "run_command",
    "terminal",
    "shell",
    "bash",
    "exec_command",
    "command",
];

const MAX_READ_ONLY_PIPELINE_SEGMENTS: usize = 8;

/// Characters/sequences rejected unconditionally anywhere in a read-only shell command string,
/// including inside single or double quotes.
fn contains_always_forbidden_raw_shell_chars(raw: &str) -> bool {
    if raw
        .bytes()
        .any(|b| b == 0 || b == b'\n' || b == b'\r' || (b < 0x20 && b != b'\t') || b == 0x7f)
    {
        return true;
    }
    if raw.contains("$(") || raw.contains("${") {
        return true;
    }
    raw.bytes().any(|b| matches!(b, b'`' | b'<' | b'>' | b'\\'))
}

fn contains_forbidden_raw_shell_chars(raw: &str) -> bool {
    if contains_always_forbidden_raw_shell_chars(raw) {
        return true;
    }
    raw.bytes().any(|b| matches!(b, b';' | b'|' | b'&'))
}

fn parse_posix_tokens_inner(command: &str, allow_quoted_chain_ops: bool) -> Option<Vec<String>> {
    if command.trim().is_empty() {
        return None;
    }
    let has_forbidden = if allow_quoted_chain_ops {
        contains_always_forbidden_raw_shell_chars(command)
    } else {
        contains_forbidden_raw_shell_chars(command)
    };
    if has_forbidden {
        return None;
    }

    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut quote: Option<char> = None;

    for ch in command.chars() {
        match quote {
            Some('\'') => {
                if ch == '\'' {
                    quote = None;
                } else {
                    current.push(ch);
                }
            }
            Some('"') => {
                if ch == '"' {
                    quote = None;
                } else if ch == '$' || ch == '`' || ch == '\\' {
                    return None;
                } else {
                    current.push(ch);
                }
            }
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    in_token = true;
                }
                c if c.is_ascii_whitespace() => {
                    if in_token {
                        tokens.push(std::mem::take(&mut current));
                        in_token = false;
                    }
                }
                '$' | '(' | ')' | '*' | '?' | '[' | ']' | '{' | '}' | '~' | '!' | '#' => {
                    return None;
                }
                '|' | '&' | ';' => {
                    return None;
                }
                c => {
                    current.push(c);
                    in_token = true;
                }
            },
            Some(_) => return None,
        }
    }

    if quote.is_some() {
        return None;
    }
    if in_token {
        tokens.push(current);
    }
    if tokens.is_empty() {
        None
    } else {
        Some(tokens)
    }
}

/// Simple fail-closed POSIX-like tokenizer for read-only shell command inspection.
///
/// Rejects empty input, control characters, shell metacharacters (`;`, `|`, `&`, `` ` ``,
/// `$(`, `${`, `<`, `>`, `\`), unclosed quotes, unquoted `$`/`(`/`)`/`*`/`?`/`[`/`]`/`{`/`}`/`~`/`!`/`#`,
/// and `$`/`` ` ``/`\` inside double quotes.
#[cfg(test)]
fn parse_simple_posix_tokens(command: &str) -> Option<Vec<String>> {
    parse_posix_tokens_inner(command, false)
}

/// Quote-aware fail-closed splitter for read-only shell pipelines and chains.
///
/// Splits ONLY on unquoted `|`, `&&`, `||`, and `;`, returning `(argv, receives_stdin_pipe)` per
/// segment (`receives_stdin_pipe` is `false` for segment 0 and `true` ONLY when the immediately
/// preceding separator was a single `|` pipe).
///
/// Rejects:
/// - Control chars, NUL, `\n`, `\r`, `` ` ``, `$(`, `${`, `<`, `>`, `\` anywhere (even inside quotes)
/// - `$`, `` ` ``, `\` inside double quotes
/// - Unquoted `$`, `(`, `)`, `*`, `?`, `[`, `]`, `{`, `}`, `~`, `!`, `#`
/// - Standalone `&`, `|&`, `;;`, `&&&`, `|||`, leading/trailing/adjacent operators, empty segments,
///   unclosed quotes, and commands exceeding [`MAX_READ_ONLY_PIPELINE_SEGMENTS`] segments.
fn split_read_only_shell_segments(command: &str) -> Option<Vec<(Vec<String>, bool)>> {
    if command.trim().is_empty() || contains_always_forbidden_raw_shell_chars(command) {
        return None;
    }

    let mut raw_segments: Vec<(&str, bool)> = Vec::new();
    let mut quote: Option<char> = None;
    let mut seg_start = 0usize;
    let mut current_receives_stdin_pipe = false;
    let mut idx = 0usize;

    while idx < command.len() {
        let ch = command[idx..].chars().next()?;
        match quote {
            Some('\'') => {
                if ch == '\'' {
                    quote = None;
                }
                idx += ch.len_utf8();
            }
            Some('"') => {
                if ch == '"' {
                    quote = None;
                } else if ch == '$' || ch == '`' || ch == '\\' {
                    return None;
                }
                idx += ch.len_utf8();
            }
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    idx += 1;
                }
                '$' | '(' | ')' | '*' | '?' | '[' | ']' | '{' | '}' | '~' | '!' | '#' => {
                    return None;
                }
                '|' | '&' | ';' => {
                    let seg = &command[seg_start..idx];
                    if seg.trim().is_empty() {
                        return None;
                    }
                    let rest = &command[idx..];
                    let (op_len, next_receives_stdin_pipe) =
                        if rest.starts_with("&&") || rest.starts_with("||") {
                            (2usize, false)
                        } else if rest.starts_with("|&") {
                            return None;
                        } else if ch == '|' {
                            (1usize, true)
                        } else if ch == ';' {
                            (1usize, false)
                        } else {
                            // Standalone `&` (backgrounding) is strictly rejected.
                            return None;
                        };
                    let after_op = idx + op_len;
                    if command
                        .as_bytes()
                        .get(after_op)
                        .is_some_and(|b| matches!(b, b'|' | b'&' | b';'))
                    {
                        return None;
                    }
                    raw_segments.push((seg, current_receives_stdin_pipe));
                    if raw_segments.len() >= MAX_READ_ONLY_PIPELINE_SEGMENTS {
                        return None;
                    }
                    current_receives_stdin_pipe = next_receives_stdin_pipe;
                    idx = after_op;
                    seg_start = after_op;
                }
                _ => {
                    idx += ch.len_utf8();
                }
            },
            Some(_) => return None,
        }
    }

    if quote.is_some() {
        return None;
    }
    let tail = &command[seg_start..];
    if tail.trim().is_empty() {
        return None;
    }
    raw_segments.push((tail, current_receives_stdin_pipe));
    if raw_segments.is_empty() || raw_segments.len() > MAX_READ_ONLY_PIPELINE_SEGMENTS {
        return None;
    }

    // Tokenize each already-split segment allowing literal `;`/`|`/`&` ONLY inside single or
    // double quotes (still strictly rejecting unquoted `;`/`|`/`&` and all always-forbidden raw
    // shell characters). Downstream command verification restricts quoted `;`/`|`/`&` solely to
    // top-level shell wrappers and explicit literal pattern/delimiter/character-set operands.
    let mut segments = Vec::with_capacity(raw_segments.len());
    for (raw_seg, receives_stdin_pipe) in raw_segments {
        let tokens = parse_posix_tokens_inner(raw_seg, true)?;
        if tokens.is_empty() {
            return None;
        }
        segments.push((tokens, receives_stdin_pipe));
    }
    Some(segments)
}

fn is_windows_drive_or_unc_path(trimmed: &str) -> bool {
    if trimmed.starts_with("\\\\") || trimmed.starts_with("//") || trimmed.starts_with('\\') {
        return true;
    }
    let bytes = trimmed.as_bytes();
    bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
}

fn is_absolute_or_home_path(trimmed: &str) -> bool {
    if trimmed.is_empty() {
        return false;
    }
    trimmed.starts_with('/')
        || trimmed.starts_with('~')
        || is_windows_drive_or_unc_path(trimmed)
        || Path::new(trimmed).is_absolute()
}

fn is_sensitive_path_segment(seg_lower: &str) -> bool {
    if seg_lower.is_empty() {
        return false;
    }
    // Reject hidden dotfile/dotdir inspection targets (`.git`, `.env*`, `.ssh`, `.netrc`,
    // `.pgpass`, `.npmrc`, `.secrets`, `.aws`, etc.) while keeping `.` and `..` handled
    // explicitly by traversal/confinement checks.
    if seg_lower.starts_with('.') && seg_lower != "." && seg_lower != ".." {
        return true;
    }
    if seg_lower.ends_with(".env")
        || seg_lower == "id_rsa"
        || seg_lower.starts_with("id_rsa.")
        || seg_lower == "id_ed25519"
        || seg_lower.starts_with("id_ed25519.")
        || seg_lower == "id_ecdsa"
        || seg_lower.starts_with("id_ecdsa.")
        || seg_lower == "auth.json"
        || seg_lower == "host.json"
        || seg_lower.contains("credential")
        || seg_lower.contains("oauth")
        || seg_lower.contains("token")
        || seg_lower.contains("secret")
        || seg_lower.contains("private_key")
        || seg_lower.contains("private-key")
        || seg_lower.ends_with(".pem")
        || seg_lower.ends_with(".key")
        || seg_lower.ends_with(".p12")
        || seg_lower.ends_with(".pfx")
    {
        return true;
    }
    false
}

/// Returns `true` when `candidate` targets a sensitive secret/credential/dotfile path, contains
/// `..` traversal, uses home/Windows-drive expansion, or escapes `workspace_root` (or uses ANY
/// absolute path when `workspace_root` is `None`).
fn is_sensitive_path_or_arg(candidate: &str, workspace_root: Option<&str>) -> bool {
    let trimmed = candidate.trim();
    if trimmed.is_empty() {
        return false;
    }
    if trimmed
        .bytes()
        .any(|b| b == 0 || b == b'\n' || b == b'\r' || (b < 0x20 && b != b'\t') || b == 0x7f)
    {
        return true;
    }

    // Reject home-directory expansion (`~`, `~/...`, `~user/...`) and Windows drive/UNC paths.
    if trimmed.starts_with('~') || is_windows_drive_or_unc_path(trimmed) {
        return true;
    }

    let lower = trimmed.to_ascii_lowercase();
    if lower == "/etc/shadow"
        || lower == "/etc/passwd"
        || lower.ends_with("/etc/shadow")
        || lower.ends_with("/etc/passwd")
        || lower == "etc/shadow"
        || lower == "etc/passwd"
    {
        return true;
    }

    // Reject `..` traversal in any segment unconditionally.
    if lower.split(['/', '\\']).any(|seg| seg == "..") {
        return true;
    }

    // Check confinement BEFORE checking dotfile/sensitive segments so an absolute path strictly
    // inside a workspace root whose own parent path contains a hidden directory (e.g.
    // `/tmp/.tmpXXXXXX/...` or `/.../.t3/worktrees/...`) inspects the workspace-relative suffix
    // rather than rejecting the workspace root's own ancestors.
    let inspect_target_owned: Option<String> = if let Some(ws_str) = workspace_root {
        let ws = Path::new(ws_str);
        if is_absolute_or_home_path(trimmed) {
            if !is_path_strictly_within_workspace(trimmed, ws) {
                return true;
            }
            let norm_root = normalize_absolute_lexical_path(ws);
            let norm_target = normalize_absolute_lexical_path(Path::new(trimmed));
            match (norm_root, norm_target) {
                (Some(r), Some(t)) => match t.strip_prefix(&r) {
                    Ok(rel) => Some(rel.to_string_lossy().into_owned()),
                    Err(_) => return true,
                },
                _ => return true,
            }
        } else {
            None
        }
    } else if is_absolute_or_home_path(trimmed) {
        // When no workspace root is bound, reject ALL absolute paths fail-closed.
        return true;
    } else {
        None
    };

    let inspect_lower = inspect_target_owned
        .as_deref()
        .map(str::to_ascii_lowercase)
        .unwrap_or(lower);
    for seg in inspect_lower.split(['/', '\\']) {
        if seg == ".." || is_sensitive_path_segment(seg) {
            return true;
        }
    }

    // Also inspect git revision-qualified file specs such as `HEAD:.env`, `HEAD:.git/config`,
    // `HEAD:/etc/passwd`, or `main:config/auth.json`.
    if let Some((_, rhs)) = trimmed.split_once(':')
        && !rhs.is_empty()
        && !trimmed.starts_with('/')
    {
        if is_absolute_or_home_path(rhs.trim()) {
            return true;
        }
        let rhs_lower = rhs.to_ascii_lowercase();
        for seg in rhs_lower.split(['/', '\\']) {
            if seg == ".." || is_sensitive_path_segment(seg) {
                return true;
            }
        }
    }

    false
}

/// Returns `true` when `s` contains shell glob or brace-expansion metacharacters that must
/// never appear in a read-only path operand (even when quoted or passed via argv).
fn contains_path_glob_or_brace_chars(s: &str) -> bool {
    s.bytes()
        .any(|b| matches!(b, b'*' | b'?' | b'[' | b']' | b'{' | b'}'))
}

/// Validates that `workspace_root` is `Some` and points to an existing absolute directory on disk,
/// returning its canonicalized path. Always returns `None` (fail closed) when `workspace_root` is
/// absent, relative, missing, or not a directory.
fn canonical_existing_workspace_root(workspace_root: Option<&str>) -> Option<PathBuf> {
    let raw = workspace_root?.trim();
    if raw.is_empty() || raw.contains('\0') {
        return None;
    }
    let ws = Path::new(raw);
    if !ws.is_absolute() {
        return None;
    }
    let meta = std::fs::metadata(ws).ok()?;
    if !meta.is_dir() {
        return None;
    }
    std::fs::canonicalize(ws).ok()
}

/// Strictly verifies a path operand resolved relative to `effective_cwd` inside an existing
/// `workspace_root` directory:
/// - Rejects empty/control/glob/brace/sensitive/dotfile/`..`/home/Windows-drive paths.
/// - Requires `workspace_root` to exist as a canonical directory on disk.
/// - Resolves relative paths against `effective_cwd` (not blindly `workspace_root`) and verifies
///   strict lexical + canonical confinement within `workspace_root` (catching both escaping
///   symlinks AND in-workspace symlinks targeting sensitive dotfiles such as `.env` or `.git`).
fn is_confined_read_only_path_in_cwd(
    candidate: &str,
    ws_path: &Path,
    effective_cwd: &Path,
) -> bool {
    if candidate.is_empty()
        || candidate != candidate.trim()
        || candidate.starts_with('=')
        || contains_path_glob_or_brace_chars(candidate)
        || contains_forbidden_raw_shell_chars(candidate)
    {
        return false;
    }
    let Some(ws_str) = ws_path.to_str() else {
        return false;
    };
    let Some(canon_root) = canonical_existing_workspace_root(Some(ws_str)) else {
        return false;
    };
    if is_sensitive_path_or_arg(candidate, Some(ws_str)) {
        return false;
    }
    let Some(norm_root) = normalize_absolute_lexical_path(ws_path) else {
        return false;
    };
    let Some(norm_cwd) = normalize_absolute_lexical_path(effective_cwd) else {
        return false;
    };
    if !norm_cwd.starts_with(&norm_root) {
        return false;
    }

    let p = Path::new(candidate);
    let joined = if p.is_absolute() {
        p.to_path_buf()
    } else {
        norm_cwd.join(p)
    };
    let Some(norm_target) = normalize_absolute_lexical_path(&joined) else {
        return false;
    };
    let Ok(rel_lexical) = norm_target.strip_prefix(&norm_root) else {
        return false;
    };
    for comp in rel_lexical.components() {
        match comp {
            std::path::Component::ParentDir => return false,
            std::path::Component::Normal(seg)
                if is_sensitive_path_segment(&seg.to_string_lossy().to_ascii_lowercase()) =>
            {
                return false;
            }
            _ => {}
        }
    }
    let Some(target_str) = norm_target.to_str() else {
        return false;
    };
    if !is_path_strictly_within_workspace(target_str, ws_path) {
        return false;
    }

    // Also verify canonical target (or nearest existing ancestor) stays inside `canon_root` AND
    // does not resolve through a symlink to a sensitive dotfile/secret inside the workspace.
    let mut probe = norm_target.as_path();
    loop {
        match std::fs::symlink_metadata(probe) {
            Ok(_) => {
                let Ok(canon_probe) = std::fs::canonicalize(probe) else {
                    return false;
                };
                let Ok(rel_canon) = canon_probe.strip_prefix(&canon_root) else {
                    return false;
                };
                for comp in rel_canon.components() {
                    if let std::path::Component::Normal(seg) = comp
                        && is_sensitive_path_segment(&seg.to_string_lossy().to_ascii_lowercase())
                    {
                        return false;
                    }
                }
                break;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let Some(parent) = probe.parent() else {
                    return false;
                };
                probe = parent;
            }
            Err(_) => return false,
        }
    }
    true
}

/// Resolves `raw_dir` (against `base_cwd`) as an existing, non-escaping, non-sensitive directory
/// strictly within `ws_path`, returning its normalized absolute path inside `ws_path`.
fn resolve_confined_existing_dir(
    raw_dir: &str,
    ws_path: &Path,
    base_cwd: &Path,
) -> Option<PathBuf> {
    if raw_dir.is_empty() || raw_dir != raw_dir.trim() {
        return None;
    }
    if !is_confined_read_only_path_in_cwd(raw_dir, ws_path, base_cwd) {
        return None;
    }
    let ws_str = ws_path.to_str()?;
    let canon_root = canonical_existing_workspace_root(Some(ws_str))?;
    let norm_root = normalize_absolute_lexical_path(ws_path)?;
    let norm_base = normalize_absolute_lexical_path(base_cwd)?;
    let p = Path::new(raw_dir);
    let joined = if p.is_absolute() {
        p.to_path_buf()
    } else {
        norm_base.join(p)
    };
    let norm_dir = normalize_absolute_lexical_path(&joined)?;
    if !norm_dir.starts_with(&norm_root) {
        return None;
    }
    let meta = std::fs::metadata(&norm_dir).ok()?;
    if !meta.is_dir() {
        return None;
    }
    let canon_dir = std::fs::canonicalize(&norm_dir).ok()?;
    let rel_canon = canon_dir.strip_prefix(&canon_root).ok()?;
    for comp in rel_canon.components() {
        if let std::path::Component::Normal(seg) = comp
            && is_sensitive_path_segment(&seg.to_string_lossy().to_ascii_lowercase())
        {
            return None;
        }
    }
    Some(norm_dir)
}

/// Strictly verifies a path argument for read-only inspection:
/// - Always fails closed when `workspace_root` is `None` or does not exist as a directory.
/// - Rejects empty/control/glob/brace/sensitive/dotfile/`..`/home/Windows-drive paths.
/// - Enforces strict canonical/lexical confinement inside `workspace_root`.
#[cfg(test)]
fn is_confined_read_only_path(candidate: &str, workspace_root: Option<&str>) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    if canonical_existing_workspace_root(Some(ws_str)).is_none() {
        return false;
    }
    let ws_path = Path::new(ws_str.trim());
    is_confined_read_only_path_in_cwd(candidate, ws_path, ws_path)
}

/// Verifies an explicit non-root path operand for search commands (`rg`, `grep`/`egrep`/`fgrep`,
/// `git grep`): must be confined inside `workspace_root`, not `-`, not a `:`-prefixed git magic
/// pathspec (e.g. `:(top)`, `:!foo`), not `.`/`./`, and not resolve to `workspace_root` itself
/// (preventing root-wide scans over dotfiles/secrets).
fn is_explicit_non_root_search_path(candidate: &str, ws_path: &Path, effective_cwd: &Path) -> bool {
    if candidate.is_empty()
        || candidate != candidate.trim()
        || candidate == "-"
        || candidate.starts_with(':')
    {
        return false;
    }
    let p = Path::new(candidate);
    if p.components()
        .all(|c| matches!(c, std::path::Component::CurDir))
    {
        return false;
    }
    if !is_confined_read_only_path_in_cwd(candidate, ws_path, effective_cwd) {
        return false;
    }
    let Some(norm_root) = normalize_absolute_lexical_path(ws_path) else {
        return false;
    };
    let Some(norm_cwd) = normalize_absolute_lexical_path(effective_cwd) else {
        return false;
    };
    let joined = if p.is_absolute() {
        p.to_path_buf()
    } else {
        norm_cwd.join(p)
    };
    let Some(norm_target) = normalize_absolute_lexical_path(&joined) else {
        return false;
    };
    if norm_target == norm_root {
        return false;
    }
    match std::fs::symlink_metadata(&norm_target) {
        Ok(_) => {
            let Some(canon_root) = ws_path
                .to_str()
                .and_then(|s| canonical_existing_workspace_root(Some(s)))
            else {
                return false;
            };
            std::fs::canonicalize(&norm_target).is_ok_and(|canon| canon != canon_root)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => true,
        Err(_) => false,
    }
}

/// Verifies a `git grep` path operand strictly:
/// - Rejects `:`-prefixed git magic pathspecs (`:(top)`, `:!foo`, etc.) and any root/escaping path.
/// - Before `--`, rejects git revision syntax (`HEAD`, `..`, `~`, `^`, `@`, `:`, etc.) so `<tree>`
///   revisions can never masquerade as path operands and trigger whole-repo tree scans.
/// - Requires the resolved target to exist on disk under `git_cwd` / `ws_path` so nonexistent
///   branch/tag/commit names (e.g. `main`, `v1.0`) never count as path operands.
fn is_existing_non_root_git_grep_path(
    candidate: &str,
    ws_path: &Path,
    git_cwd: &Path,
    before_sep: bool,
) -> bool {
    if candidate.starts_with(':') || !is_explicit_non_root_search_path(candidate, ws_path, git_cwd)
    {
        return false;
    }
    if before_sep
        && (candidate.eq_ignore_ascii_case("HEAD")
            || candidate.eq_ignore_ascii_case("FETCH_HEAD")
            || candidate.eq_ignore_ascii_case("ORIG_HEAD")
            || candidate.eq_ignore_ascii_case("MERGE_HEAD")
            || candidate.eq_ignore_ascii_case("CHERRY_PICK_HEAD")
            || candidate.eq_ignore_ascii_case("REVERT_HEAD")
            || candidate.contains("..")
            || candidate.contains('~')
            || candidate.contains('^')
            || candidate.contains('@')
            || candidate.contains(':'))
    {
        return false;
    }
    let Some(norm_cwd) = normalize_absolute_lexical_path(git_cwd) else {
        return false;
    };
    let p = Path::new(candidate);
    let joined = if p.is_absolute() {
        p.to_path_buf()
    } else {
        norm_cwd.join(p)
    };
    let Some(norm_target) = normalize_absolute_lexical_path(&joined) else {
        return false;
    };
    std::fs::symlink_metadata(&norm_target).is_ok()
}

/// Positive allowlist for ripgrep `--glob` / `--iglob` / `-g` values.
/// Permits ONLY simple safe code/doc extension or subdir globs (e.g. `*.rs`, `*.ts`, `*.tsx`,
/// `*.md`, `src/*.rs`) with zero dotfiles, traversal, sensitive keywords, or catch-all `*`.
fn is_safe_rg_glob(raw: &str) -> bool {
    const SAFE_RG_GLOB_EXTENSIONS: &[&str] = &[
        "rs", "ts", "tsx", "js", "jsx", "mjs", "cjs", "md", "toml", "sql", "css", "scss", "html",
        "py", "go", "java", "kt", "swift", "c", "h", "cpp", "hpp", "cc", "rb", "php", "proto",
        "graphql", "vue", "svelte",
    ];
    const FORBIDDEN_GLOB_SUBSTRINGS: &[&str] = &[
        "env",
        "key",
        "pem",
        "p12",
        "pfx",
        "secret",
        "token",
        "cred",
        "oauth",
        "auth",
        "host",
        "git",
        "ssh",
        "netrc",
        "pgpass",
        "npmrc",
        "passwd",
        "shadow",
        "id_rsa",
        "id_ed25519",
        "id_ecdsa",
    ];

    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('/')
        || trimmed.starts_with('.')
        || trimmed.starts_with('!')
        || trimmed.contains("..")
        || trimmed.bytes().any(|b| {
            b == 0
                || b < 0x20
                || b == 0x7f
                || matches!(b, b'\\' | b'?' | b'[' | b']' | b'{' | b'}' | b'~' | b'!')
        })
    {
        return false;
    }

    let lower = trimmed.to_ascii_lowercase();
    if FORBIDDEN_GLOB_SUBSTRINGS
        .iter()
        .any(|needle| lower.contains(needle))
    {
        return false;
    }

    let parts: Vec<&str> = trimmed.split('/').collect();
    let Some((last, dirs)) = parts.split_last() else {
        return false;
    };
    for dir in dirs {
        if dir.is_empty()
            || dir.starts_with('.')
            || !dir
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return false;
        }
    }
    let Some(ext) = last.strip_prefix("*.") else {
        return false;
    };
    let ext_lower = ext.to_ascii_lowercase();
    SAFE_RG_GLOB_EXTENSIONS.contains(&ext_lower.as_str())
}

fn is_git_config_file_safe(config_path: &Path, expected_parent_dir: &Path) -> bool {
    const FORBIDDEN_GIT_CONFIG_SECTIONS: &[&str] = &[
        "blame",
        "extensions",
        "pager",
        "gpg",
        "diff",
        "merge",
        "include",
        "includeif",
        "credential",
        "filter",
        "alias",
        "url",
        "insteadof",
        "submodule",
        "http",
    ];
    const FORBIDDEN_GIT_CONFIG_KEYS: &[&str] = &[
        "ignorerevsfile",
        "ignore_revs_file",
        "program",
        "showsignature",
        "worktree",
        "fsmonitor",
        "external",
        "textconv",
        "pager",
        "sshcommand",
        "askpass",
        "hookspath",
        "editor",
        "sequenceeditor",
        "filter",
        "command",
        "proxy",
        "include",
        "clean",
        "smudge",
        "process",
        "helper",
        "driver",
        "uploadpack",
        "receivepack",
    ];

    let Ok(cfg_meta) = std::fs::symlink_metadata(config_path) else {
        return false;
    };
    if cfg_meta.file_type().is_symlink() || !cfg_meta.is_file() {
        return false;
    }
    let Ok(canon_cfg) = std::fs::canonicalize(config_path) else {
        return false;
    };
    if !canon_cfg.starts_with(expected_parent_dir) {
        return false;
    }
    let Ok(contents) = std::fs::read_to_string(&canon_cfg) else {
        return false;
    };

    for raw_line in contents.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';') {
            continue;
        }
        // Fail closed on NUL bytes, key-line continuations, or ANY line containing more than one
        // `[` character (blocking multi-section header lines like `[core] [include]`).
        if trimmed.contains('\0')
            || (!trimmed.contains('=') && trimmed.ends_with('\\'))
            || trimmed.bytes().filter(|&b| b == b'[').count() > 1
        {
            return false;
        }
        let lower = trimmed.to_ascii_lowercase();
        let remainder = if lower.starts_with('[') {
            let Some(end_bracket) = lower.find(']') else {
                return false;
            };
            let section_inner = lower[1..end_bracket].trim();
            if section_inner.is_empty()
                || FORBIDDEN_GIT_CONFIG_SECTIONS
                    .iter()
                    .any(|bad| section_inner.starts_with(bad))
            {
                return false;
            }
            lower[end_bracket + 1..].trim()
        } else {
            if lower.contains('[') {
                return false;
            }
            lower.as_str()
        };
        if remainder.is_empty() || remainder.starts_with('#') || remainder.starts_with(';') {
            continue;
        }
        let key_part = remainder
            .split_once('=')
            .map(|(lhs, _)| lhs)
            .unwrap_or(remainder)
            .trim();
        if FORBIDDEN_GIT_CONFIG_KEYS
            .iter()
            .any(|bad| key_part.contains(bad))
        {
            return false;
        }
    }

    true
}

/// Fail-closed check ensuring `<git_dir>/config` inside `workspace_root` does not configure
/// helper binaries (`fsmonitor`, `external`, `textconv`, `pager`, `sshcommand`, `askpass`,
/// `hookspath`, `editor`, `sequenceeditor`, `filter`, `include`, etc.) and that `.git` is a
/// real directory strictly within `workspace_root` (never walking above `workspace_root` and
/// rejecting `.git` symlinks or `.git` files pointing outside).
fn is_workspace_git_config_safe_for_read_only(workspace_root: &Path, git_cwd: &Path) -> bool {
    let Ok(canon_root) = std::fs::canonicalize(workspace_root) else {
        return false;
    };
    let Ok(root_meta) = std::fs::metadata(&canon_root) else {
        return false;
    };
    if !root_meta.is_dir() {
        return false;
    }
    let Ok(canon_cwd) = std::fs::canonicalize(git_cwd) else {
        return false;
    };
    let Ok(cwd_meta) = std::fs::metadata(&canon_cwd) else {
        return false;
    };
    if !cwd_meta.is_dir() || !canon_cwd.starts_with(&canon_root) {
        return false;
    }

    let mut cur = canon_cwd.as_path();
    let git_dir = loop {
        let candidate = cur.join(".git");
        match std::fs::symlink_metadata(&candidate) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    return false;
                }
                let Ok(canon_git) = std::fs::canonicalize(&candidate) else {
                    return false;
                };
                if !canon_git.starts_with(&canon_root) {
                    return false;
                }
                break canon_git;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if cur == canon_root {
                    return false;
                }
                let Some(parent) = cur.parent() else {
                    return false;
                };
                if !parent.starts_with(&canon_root) {
                    return false;
                }
                cur = parent;
            }
            Err(_) => return false,
        }
    };

    // Fail closed if `<git_dir>/config.worktree` exists, is a symlink, or cannot be inspected.
    let worktree_config_path = git_dir.join("config.worktree");
    match std::fs::symlink_metadata(&worktree_config_path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        _ => return false,
    }

    // Fail closed if `<git_dir>/commondir` exists, is a symlink, or cannot be inspected, since
    // Git resolves shared config/objects/hooks via `commondir` outside `<git_dir>`.
    let commondir_path = git_dir.join("commondir");
    match std::fs::symlink_metadata(&commondir_path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        _ => return false,
    }

    is_git_config_file_safe(&git_dir.join("config"), &git_dir)
}

/// Fail-closed check for bound-workspace `AutoEdit` git commands: supports both normal `.git`
/// directories and Git worktree `.git` pointer files (`gitdir: <path>`, resolving optional
/// `commondir`) while enforcing the same safe `config` check on the resolved repo config.
fn is_workspace_git_config_safe_for_auto_edit(workspace_root: &Path, git_cwd: &Path) -> bool {
    let Ok(canon_root) = std::fs::canonicalize(workspace_root) else {
        return false;
    };
    let Ok(root_meta) = std::fs::metadata(&canon_root) else {
        return false;
    };
    if !root_meta.is_dir() {
        return false;
    }
    let Ok(canon_cwd) = std::fs::canonicalize(git_cwd) else {
        return false;
    };
    let Ok(cwd_meta) = std::fs::metadata(&canon_cwd) else {
        return false;
    };
    if !cwd_meta.is_dir() || !canon_cwd.starts_with(&canon_root) {
        return false;
    }

    let mut cur = canon_cwd.as_path();
    let (candidate, meta, git_container_dir) = loop {
        let candidate = cur.join(".git");
        match std::fs::symlink_metadata(&candidate) {
            Ok(meta) => break (candidate, meta, cur),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if cur == canon_root {
                    return false;
                }
                let Some(parent) = cur.parent() else {
                    return false;
                };
                if !parent.starts_with(&canon_root) {
                    return false;
                }
                cur = parent;
            }
            Err(_) => return false,
        }
    };

    if meta.file_type().is_symlink() {
        return false;
    }

    if meta.is_dir() {
        let Ok(canon_git) = std::fs::canonicalize(&candidate) else {
            return false;
        };
        if !canon_git.starts_with(&canon_root) {
            return false;
        }
        if !matches!(
            std::fs::symlink_metadata(canon_git.join("config.worktree")),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound
        ) {
            return false;
        }
        if !matches!(
            std::fs::symlink_metadata(canon_git.join("commondir")),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound
        ) {
            return false;
        }
        return is_git_config_file_safe(&canon_git.join("config"), &canon_git);
    }

    if !meta.is_file() {
        return false;
    }

    let Ok(dot_git_contents) = std::fs::read_to_string(&candidate) else {
        return false;
    };
    let Some(raw_gitdir) = dot_git_contents
        .trim_end_matches(['\r', '\n'])
        .strip_prefix("gitdir:")
    else {
        return false;
    };
    if raw_gitdir.contains('\n') || raw_gitdir.contains('\r') || raw_gitdir.contains('\0') {
        return false;
    }
    let raw_gitdir = raw_gitdir.trim().trim_end_matches(['/', '\\']);
    if raw_gitdir.is_empty() {
        return false;
    }
    let gitdir_path = {
        let p = Path::new(raw_gitdir);
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            git_container_dir.join(p)
        }
    };
    let Ok(gd_meta) = std::fs::symlink_metadata(&gitdir_path) else {
        return false;
    };
    if gd_meta.file_type().is_symlink() || !gd_meta.is_dir() {
        return false;
    }
    let Ok(canon_git_dir) = std::fs::canonicalize(&gitdir_path) else {
        return false;
    };

    if !matches!(
        std::fs::symlink_metadata(canon_git_dir.join("config.worktree")),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound
    ) {
        return false;
    }

    let commondir_path = canon_git_dir.join("commondir");
    let config_dir = match std::fs::symlink_metadata(&commondir_path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => canon_git_dir.clone(),
        Ok(cm_meta) => {
            if cm_meta.file_type().is_symlink() || !cm_meta.is_file() {
                return false;
            }
            let Ok(common_contents) = std::fs::read_to_string(&commondir_path) else {
                return false;
            };
            let raw_common = common_contents.trim_end_matches(['\r', '\n']);
            if raw_common.contains('\n') || raw_common.contains('\r') || raw_common.contains('\0') {
                return false;
            }
            let raw_common = raw_common.trim().trim_end_matches(['/', '\\']);
            if raw_common.is_empty() {
                return false;
            }
            let resolved_common = {
                let p = Path::new(raw_common);
                if p.is_absolute() {
                    p.to_path_buf()
                } else {
                    canon_git_dir.join(p)
                }
            };
            let Ok(common_meta) = std::fs::symlink_metadata(&resolved_common) else {
                return false;
            };
            if common_meta.file_type().is_symlink() || !common_meta.is_dir() {
                return false;
            }
            let Ok(canon_common) = std::fs::canonicalize(&resolved_common) else {
                return false;
            };
            if !matches!(
                std::fs::symlink_metadata(canon_common.join("config.worktree")),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound
            ) {
                return false;
            }
            let local_cfg = canon_git_dir.join("config");
            if !matches!(
                std::fs::symlink_metadata(&local_cfg),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound
            ) && !is_git_config_file_safe(&local_cfg, &canon_git_dir)
            {
                return false;
            }
            canon_common
        }
        Err(_) => return false,
    };

    is_git_config_file_safe(&config_dir.join("config"), &config_dir)
}

fn token_arg_has_sensitive_value(token: &str, workspace_root: Option<&str>) -> bool {
    if is_sensitive_path_or_arg(token, workspace_root) {
        return true;
    }
    if let Some((_, val)) = token.split_once('=')
        && is_sensitive_path_or_arg(val, workspace_root)
    {
        return true;
    }
    // Check attached short-flag path forms such as `-C/etc/shadow` or `-f.env` using UTF-8-safe
    // char iteration (never byte-slicing `&token[2..]`, which panics on multi-byte flags like `-é`).
    let mut chars = token.chars();
    if chars.next() == Some('-')
        && let Some(flag_ch) = chars.next()
        && flag_ch != '-'
    {
        let rest = chars.as_str();
        if !rest.is_empty() && is_sensitive_path_or_arg(rest, workspace_root) {
            return true;
        }
    }
    false
}

/// Checks whether `arg` is a short ASCII flag cluster (`-la`, `-rn`) where every flag char is in
/// `allowed_chars`. UTF-8 safe (never panics on non-ASCII inputs like `-é` or `-🦀`).
fn is_short_flag_cluster(arg: &str, allowed_chars: &[char]) -> bool {
    let Some(rest) = arg.strip_prefix('-') else {
        return false;
    };
    !rest.is_empty() && !rest.starts_with('-') && rest.chars().all(|c| allowed_chars.contains(&c))
}

fn is_ascii_uint(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn is_safe_git_ref_or_confined_path_in_cwd(arg: &str, ws_path: &Path, git_cwd: &Path) -> bool {
    if arg.is_empty() || arg != arg.trim() {
        return false;
    }
    let Some(ws_str) = ws_path.to_str() else {
        return false;
    };
    if contains_path_glob_or_brace_chars(arg) || is_sensitive_path_or_arg(arg, Some(ws_str)) {
        return false;
    }
    if let Some((lhs, rhs)) = arg.split_once(':') {
        if lhs.trim().is_empty() && rhs.trim().is_empty() {
            return false;
        }
        if !lhs.trim().is_empty()
            && (contains_path_glob_or_brace_chars(lhs)
                || is_sensitive_path_or_arg(lhs, Some(ws_str)))
        {
            return false;
        }
        return rhs.is_empty() || is_confined_read_only_path_in_cwd(rhs, ws_path, git_cwd);
    }
    is_confined_read_only_path_in_cwd(arg, ws_path, git_cwd)
}

fn is_safe_git_read_only_argv_in_cwd(
    args: &[String],
    ws_path: &Path,
    effective_cwd: &Path,
) -> bool {
    let Some(ws_str) = ws_path.to_str() else {
        return false;
    };
    let mut git_cwd = effective_cwd.to_path_buf();

    // Parse git global flags strictly before the subcommand, resolving each `-C <dir>`
    // sequentially strictly within `ws_path`.
    let mut idx = 0usize;
    while idx < args.len() {
        let tok = args[idx].as_str();
        if !tok.starts_with('-') {
            break;
        }
        match tok {
            "--no-pager" | "--literal-pathspecs" | "--no-optional-locks" | "--bare" => {
                idx += 1;
            }
            "-C" => {
                let Some(dir) = args.get(idx + 1) else {
                    return false;
                };
                let Some(next_cwd) = resolve_confined_existing_dir(dir, ws_path, &git_cwd) else {
                    return false;
                };
                git_cwd = next_cwd;
                idx += 2;
            }
            _ => {
                if let Some(dir) = tok.strip_prefix("-C")
                    && !dir.is_empty()
                {
                    let Some(next_cwd) = resolve_confined_existing_dir(dir, ws_path, &git_cwd)
                    else {
                        return false;
                    };
                    git_cwd = next_cwd;
                    idx += 1;
                    continue;
                }
                // Reject `-c`, `--config-env`, `--git-dir`, `--work-tree`, `--exec-path`,
                // `--upload-pack`, `--receive-pack`, and any other unknown global option.
                return false;
            }
        }
    }

    // Fail closed if `.git` is missing/symlinked/escaping or `<git_dir>/config` configures any
    // helper binary (`fsmonitor`, `external`, `textconv`, `pager`, `sshcommand`, `askpass`,
    // `hookspath`, `editor`, `sequenceeditor`, `filter`, `include`, etc.).
    if !is_workspace_git_config_safe_for_read_only(ws_path, &git_cwd) {
        return false;
    }

    let Some(subcmd) = args.get(idx).map(String::as_str) else {
        return false;
    };
    let sub_args = &args[idx + 1..];

    // Universally reject dangerous git options in any subcommand position.
    for arg in sub_args {
        let a = arg.as_str();
        if a == "-c"
            || a == "--config-env"
            || a.starts_with("--config-env=")
            || a == "--git-dir"
            || a.starts_with("--git-dir=")
            || a == "--work-tree"
            || a.starts_with("--work-tree=")
            || a == "--exec-path"
            || a.starts_with("--exec-path=")
            || a == "--upload-pack"
            || a.starts_with("--upload-pack=")
            || a == "--receive-pack"
            || a.starts_with("--receive-pack=")
            || a == "--output"
            || a.starts_with("--output=")
            || a == "-o"
            || (a.starts_with("-o") && !a.starts_with("--"))
            || a == "--ext-diff"
            || a == "--textconv"
            || a == "--no-index"
            || a == "--open-files-in-pager"
            || a == "-O"
            || a == "--paginate"
        {
            return false;
        }
    }

    match subcmd {
        "status" => {
            let mut after_sep = false;
            for arg in sub_args {
                let a = arg.as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "-s" | "--short"
                            | "-b"
                            | "--branch"
                            | "--show-stash"
                            | "--porcelain"
                            | "--porcelain=v1"
                            | "--porcelain=v2"
                            | "--long"
                            | "-v"
                            | "--verbose"
                            | "-u"
                            | "-uno"
                            | "-unormal"
                            | "-uall"
                            | "--untracked-files"
                            | "--untracked-files=no"
                            | "--untracked-files=normal"
                            | "--untracked-files=all"
                            | "--ignored"
                            | "--ignored=no"
                            | "--ignored=traditional"
                            | "--ignored=matching"
                            | "--ahead-behind"
                            | "--no-ahead-behind"
                            | "--renames"
                            | "--no-renames"
                            | "--find-renames"
                            | "-z"
                            | "--column"
                            | "--no-column"
                    ) || is_short_flag_cluster(a, &['s', 'b', 'v', 'z']);
                    if !ok {
                        return false;
                    }
                } else if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
            }
            true
        }
        "log" => {
            let mut after_sep = false;
            let mut saw_patch_flag = false;
            let mut saw_no_ext_diff = false;
            let mut saw_no_textconv = false;
            let mut i = 0usize;
            while i < sub_args.len() {
                let a = sub_args[i].as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    i += 1;
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if a == "-n" || a == "--max-count" || a == "--skip" {
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if matches!(
                    a,
                    "--since"
                        | "--after"
                        | "--until"
                        | "--before"
                        | "--author"
                        | "--committer"
                        | "--grep"
                        | "--pretty"
                        | "--format"
                        | "--date"
                        | "-S"
                        | "-G"
                ) {
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if val.trim().is_empty() || val.starts_with('-') {
                        return false;
                    }
                    if matches!(a, "-S" | "-G") {
                        saw_patch_flag = true;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    if matches!(a, "-p" | "--patch" | "-u" | "--cc" | "-c" | "-m") {
                        saw_patch_flag = true;
                    }
                    if a == "--no-ext-diff" {
                        saw_no_ext_diff = true;
                    }
                    if a == "--no-textconv" {
                        saw_no_textconv = true;
                    }
                    let ok = matches!(
                        a,
                        "--oneline"
                            | "--stat"
                            | "--numstat"
                            | "--shortstat"
                            | "--name-only"
                            | "--name-status"
                            | "--graph"
                            | "--decorate"
                            | "--decorate=short"
                            | "--decorate=full"
                            | "--decorate=auto"
                            | "--decorate=no"
                            | "--no-decorate"
                            | "--all"
                            | "--branches"
                            | "--tags"
                            | "--remotes"
                            | "--first-parent"
                            | "--merges"
                            | "--no-merges"
                            | "--reverse"
                            | "--abbrev-commit"
                            | "--no-abbrev-commit"
                            | "--follow"
                            | "-p"
                            | "--patch"
                            | "--no-patch"
                            | "-s"
                            | "--no-textconv"
                            | "--no-ext-diff"
                            | "--color"
                            | "--no-color"
                    ) || a.strip_prefix('-').is_some_and(is_ascii_uint)
                        || a.strip_prefix("-n").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-count=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--skip=").is_some_and(is_ascii_uint)
                        || a.starts_with("--pretty=")
                        || a.starts_with("--format=")
                        || a.starts_with("--date=")
                        || a.starts_with("--since=")
                        || a.starts_with("--after=")
                        || a.starts_with("--until=")
                        || a.starts_with("--before=")
                        || a.starts_with("--author=")
                        || a.starts_with("--committer=")
                        || a.starts_with("--grep=")
                        || a.starts_with("--color=");
                    if !ok {
                        return false;
                    }
                } else if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
                i += 1;
            }
            !saw_patch_flag || (saw_no_ext_diff && saw_no_textconv)
        }
        "diff" => {
            let mut after_sep = false;
            let mut saw_no_ext_diff = false;
            let mut saw_no_textconv = false;
            let mut i = 0usize;
            while i < sub_args.len() {
                let a = sub_args[i].as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    i += 1;
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if a == "-U" {
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    if a == "--no-ext-diff" {
                        saw_no_ext_diff = true;
                    }
                    if a == "--no-textconv" {
                        saw_no_textconv = true;
                    }
                    let ok = matches!(
                        a,
                        "--cached"
                            | "--staged"
                            | "--stat"
                            | "--numstat"
                            | "--shortstat"
                            | "--summary"
                            | "--name-only"
                            | "--name-status"
                            | "--check"
                            | "--compact-summary"
                            | "--raw"
                            | "--patch"
                            | "-p"
                            | "-w"
                            | "--ignore-all-space"
                            | "-b"
                            | "--ignore-space-change"
                            | "--ignore-space-at-eol"
                            | "--ignore-blank-lines"
                            | "--word-diff"
                            | "--color"
                            | "--no-color"
                            | "--no-ext-diff"
                            | "--no-textconv"
                            | "--no-prefix"
                            | "--submodule"
                            | "--find-renames"
                            | "-M"
                            | "--find-copies"
                            | "-C"
                            | "--relative"
                    ) || a.strip_prefix("-U").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--unified=").is_some_and(is_ascii_uint)
                        || a.starts_with("--word-diff=")
                        || a.starts_with("--color=")
                        || a.starts_with("--submodule=")
                        || a.starts_with("--find-renames=")
                        || a.starts_with("--diff-filter=")
                        || a.starts_with("--relative=");
                    if !ok {
                        return false;
                    }
                } else if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
                i += 1;
            }
            saw_no_ext_diff && saw_no_textconv
        }
        "show" => {
            let mut after_sep = false;
            let mut saw_no_ext_diff = false;
            let mut saw_no_textconv = false;
            for arg in sub_args {
                let a = arg.as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    if a == "--no-ext-diff" {
                        saw_no_ext_diff = true;
                    }
                    if a == "--no-textconv" {
                        saw_no_textconv = true;
                    }
                    let ok = matches!(
                        a,
                        "--stat"
                            | "--numstat"
                            | "--shortstat"
                            | "--name-only"
                            | "--name-status"
                            | "--oneline"
                            | "--no-patch"
                            | "-s"
                            | "-p"
                            | "--patch"
                            | "--color"
                            | "--no-color"
                            | "--no-ext-diff"
                            | "--no-textconv"
                            | "--abbrev-commit"
                            | "--no-abbrev-commit"
                    ) || a.starts_with("--pretty=")
                        || a.starts_with("--format=")
                        || a.starts_with("--date=")
                        || a.starts_with("--color=");
                    if !ok {
                        return false;
                    }
                } else if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
            }
            saw_no_ext_diff && saw_no_textconv
        }
        "rev-parse" => {
            for arg in sub_args {
                let a = arg.as_str();
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--abbrev-ref"
                            | "--short"
                            | "--verify"
                            | "--show-toplevel"
                            | "--show-prefix"
                            | "--show-cdup"
                            | "--is-inside-work-tree"
                            | "--is-bare-repository"
                            | "--symbolic"
                            | "--symbolic-full-name"
                            | "--quiet"
                            | "-q"
                            | "--"
                    ) || a.strip_prefix("--short=").is_some_and(is_ascii_uint)
                        || a.starts_with("--abbrev-ref=");
                    if !ok {
                        return false;
                    }
                } else if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
            }
            true
        }
        "ls-files" => {
            let mut after_sep = false;
            for arg in sub_args {
                let a = arg.as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--cached"
                            | "-d"
                            | "--deleted"
                            | "-m"
                            | "--modified"
                            | "--others"
                            | "--ignored"
                            | "-s"
                            | "--stage"
                            | "-u"
                            | "--unmerged"
                            | "-k"
                            | "--killed"
                            | "--exclude-standard"
                            | "-z"
                            | "--full-name"
                            | "--error-unmatch"
                    ) || is_short_flag_cluster(a, &['d', 'm', 's', 'u', 'k', 'z']);
                    if !ok {
                        return false;
                    }
                } else if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
            }
            true
        }
        "ls-tree" => {
            let mut after_sep = false;
            let mut positional = 0usize;
            for arg in sub_args {
                let a = arg.as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "-d" | "-r"
                            | "-t"
                            | "-l"
                            | "--long"
                            | "-z"
                            | "--name-only"
                            | "--name-status"
                            | "--full-name"
                            | "--full-tree"
                            | "--abbrev"
                    ) || is_short_flag_cluster(a, &['d', 'r', 't', 'l', 'z'])
                        || a.strip_prefix("--abbrev=").is_some_and(is_ascii_uint)
                        || a.starts_with("--format=");
                    if !ok {
                        return false;
                    }
                } else {
                    if positional == 0 {
                        if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                            return false;
                        }
                    } else if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    positional += 1;
                }
            }
            positional >= 1
        }
        "describe" => {
            for arg in sub_args {
                let a = arg.as_str();
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--tags"
                            | "--all"
                            | "--long"
                            | "--exact-match"
                            | "--always"
                            | "--dirty"
                            | "--broken"
                            | "--first-parent"
                            | "--contains"
                            | "--"
                    ) || a.strip_prefix("--abbrev=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--candidates=").is_some_and(is_ascii_uint)
                        || a.starts_with("--dirty=")
                        || a.starts_with("--match=")
                        || a.starts_with("--exclude=");
                    if !ok {
                        return false;
                    }
                } else if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
            }
            true
        }
        "blame" => {
            let mut after_sep = false;
            let mut saw_no_textconv = false;
            let mut i = 0usize;
            let mut positional = 0usize;
            while i < sub_args.len() {
                let a = sub_args[i].as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    positional += 1;
                    i += 1;
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if a == "-L" {
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if val.trim().is_empty() || val.starts_with('-') {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    if a == "--no-textconv" {
                        saw_no_textconv = true;
                    }
                    let ok = matches!(
                        a,
                        "-n" | "--show-number"
                            | "-e"
                            | "--show-email"
                            | "-w"
                            | "-s"
                            | "-l"
                            | "-t"
                            | "-f"
                            | "--show-name"
                            | "--line-porcelain"
                            | "--porcelain"
                            | "--incremental"
                            | "--color-lines"
                            | "--no-textconv"
                    ) || a.strip_prefix("-L").is_some_and(|v| !v.is_empty())
                        || a.starts_with("--date=")
                        || a.strip_prefix("--abbrev=").is_some_and(is_ascii_uint);
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    positional += 1;
                }
                i += 1;
            }
            saw_no_textconv && positional >= 1
        }
        "shortlog" => {
            let mut after_sep = false;
            for arg in sub_args {
                let a = arg.as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--summary"
                            | "--numbered"
                            | "--email"
                            | "--committer"
                            | "--no-merges"
                            | "--all"
                            | "--branches"
                            | "--tags"
                    ) || is_short_flag_cluster(a, &['s', 'n', 'e'])
                        || a.starts_with("--since=")
                        || a.starts_with("--until=");
                    if !ok {
                        return false;
                    }
                } else if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
            }
            true
        }
        "grep" => {
            let mut after_sep = false;
            let mut saw_explicit_pattern = false;
            let mut saw_positional_pattern = false;
            let mut path_count = 0usize;
            let mut i = 0usize;
            while i < sub_args.len() {
                let a = sub_args[i].as_str();
                if after_sep {
                    if !is_existing_non_root_git_grep_path(a, ws_path, &git_cwd, false) {
                        return false;
                    }
                    path_count += 1;
                    i += 1;
                    continue;
                }
                if a == "--" {
                    if path_count > 0 {
                        return false;
                    }
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if a == "-e" {
                    if saw_positional_pattern {
                        return false;
                    }
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if val.is_empty() {
                        return false;
                    }
                    saw_explicit_pattern = true;
                    i += 2;
                    continue;
                }
                if matches!(a, "-A" | "-B" | "-C" | "--max-depth") {
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--line-number"
                            | "--ignore-case"
                            | "--word-regexp"
                            | "--fixed-strings"
                            | "--extended-regexp"
                            | "--perl-regexp"
                            | "--invert-match"
                            | "--files-with-matches"
                            | "--files-without-match"
                            | "--count"
                            | "--quiet"
                            | "--heading"
                            | "--break"
                            | "--cached"
                            | "--color"
                            | "--no-color"
                    ) || is_short_flag_cluster(
                        a,
                        &['n', 'i', 'w', 'F', 'E', 'P', 'v', 'l', 'L', 'h', 'H', 'q'],
                    ) || a.strip_prefix("-A").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-B").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-C").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-depth=").is_some_and(is_ascii_uint)
                        || a.starts_with("--color=");
                    if !ok {
                        return false;
                    }
                } else if !saw_explicit_pattern && !saw_positional_pattern {
                    saw_positional_pattern = true;
                } else {
                    if !is_existing_non_root_git_grep_path(a, ws_path, &git_cwd, true) {
                        return false;
                    }
                    path_count += 1;
                }
                i += 1;
            }
            (saw_explicit_pattern || saw_positional_pattern) && path_count >= 1
        }
        "cat-file" => {
            let mut positional = 0usize;
            for arg in sub_args {
                let a = arg.as_str();
                if a.starts_with('-') {
                    let ok = matches!(a, "-t" | "-s" | "-e" | "-p");
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    positional += 1;
                }
            }
            positional >= 1
        }
        "merge-base" => {
            let mut positional = 0usize;
            for arg in sub_args {
                let a = arg.as_str();
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--is-ancestor" | "--all" | "--octopus" | "--independent" | "--fork-point"
                    );
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    positional += 1;
                }
            }
            positional >= 2
        }
        "rev-list" => {
            let mut after_sep = false;
            let mut i = 0usize;
            let mut positional = 0usize;
            while i < sub_args.len() {
                let a = sub_args[i].as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    i += 1;
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if a == "-n" || a == "--max-count" {
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--count"
                            | "--first-parent"
                            | "--merges"
                            | "--no-merges"
                            | "--left-right"
                            | "--left-only"
                            | "--right-only"
                            | "--reverse"
                            | "--all"
                            | "--branches"
                            | "--tags"
                            | "--remotes"
                            | "--abbrev-commit"
                            | "--oneline"
                    ) || a.strip_prefix("-n").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-count=").is_some_and(is_ascii_uint)
                        || a.starts_with("--since=")
                        || a.starts_with("--until=");
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    positional += 1;
                }
                i += 1;
            }
            positional >= 1
                || sub_args
                    .iter()
                    .any(|a| matches!(a.as_str(), "--all" | "--branches" | "--tags" | "--remotes"))
        }
        "branch" => {
            let mut expect_ref_val = false;
            let mut saw_list = false;
            for arg in sub_args {
                let a = arg.as_str();
                if expect_ref_val {
                    if a.starts_with('-')
                        || !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd)
                    {
                        return false;
                    }
                    expect_ref_val = false;
                    continue;
                }
                match a {
                    "-a" | "--all" | "-r" | "--remotes" | "-v" | "-vv" | "--verbose"
                    | "--show-current" | "--color" | "--no-color" | "--abbrev" | "--no-abbrev"
                    | "-i" | "--ignore-case" | "--no-merged" | "--merged" => {}
                    "--list" => {
                        saw_list = true;
                    }
                    "--contains" | "--no-contains" | "--points-at" => {
                        expect_ref_val = true;
                    }
                    _ if a.starts_with("--contains=")
                        || a.starts_with("--no-contains=")
                        || a.starts_with("--merged=")
                        || a.starts_with("--no-merged=")
                        || a.starts_with("--points-at=")
                        || a.starts_with("--sort=")
                        || a.starts_with("--format=")
                        || a.starts_with("--color=")
                        || a.starts_with("--abbrev=") => {}
                    _ if a.starts_with('-') => return false,
                    // Bare positional args are only permitted as filter patterns after `--list`.
                    _ => {
                        if !saw_list || is_sensitive_path_or_arg(a, Some(ws_str)) {
                            return false;
                        }
                    }
                }
            }
            !expect_ref_val
        }
        "tag" => {
            let mut saw_list = false;
            let mut expect_val = false;
            for arg in sub_args {
                let a = arg.as_str();
                if expect_val {
                    if a.starts_with('-')
                        || !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd)
                    {
                        return false;
                    }
                    expect_val = false;
                    continue;
                }
                match a {
                    "-l" | "--list" => saw_list = true,
                    "-i" | "--ignore-case" | "--no-merged" | "--merged" | "--color"
                    | "--no-color" => {}
                    "-n" | "--contains" | "--no-contains" | "--points-at" => {
                        expect_val = true;
                    }
                    _ if a.strip_prefix("-n").is_some_and(is_ascii_uint)
                        || a.starts_with("--sort=")
                        || a.starts_with("--format=")
                        || a.starts_with("--contains=")
                        || a.starts_with("--no-contains=")
                        || a.starts_with("--merged=")
                        || a.starts_with("--no-merged=")
                        || a.starts_with("--points-at=") => {}
                    _ if a.starts_with('-') => return false,
                    _ => {
                        if !saw_list || is_sensitive_path_or_arg(a, Some(ws_str)) {
                            return false;
                        }
                    }
                }
            }
            saw_list && !expect_val
        }
        // Explicitly disallow network-capable `git remote show`: allow ONLY `git remote` with no
        // args or `-v` / `--verbose`.
        "remote" => match sub_args {
            [] => true,
            [only] => matches!(only.as_str(), "-v" | "--verbose"),
            _ => false,
        },
        _ => false,
    }
}

fn is_safe_head_tail_count(val: &str, allow_plus: bool) -> bool {
    if let Some(rest) = val.strip_prefix('+') {
        allow_plus && is_ascii_uint(rest)
    } else {
        is_ascii_uint(val)
    }
}

fn is_safe_find_numeric_arg(val: &str) -> bool {
    let trimmed = val.trim();
    if trimmed.is_empty() {
        return false;
    }
    let body = trimmed
        .strip_prefix('+')
        .or_else(|| trimmed.strip_prefix('-'))
        .unwrap_or(trimmed);
    if body.is_empty() {
        return false;
    }
    let digits = body
        .strip_suffix(|c: char| matches!(c, 'b' | 'c' | 'w' | 'k' | 'M' | 'G'))
        .unwrap_or(body);
    is_ascii_uint(digits)
}

fn is_positive_ascii_uint(s: &str) -> bool {
    is_ascii_uint(s) && s.parse::<u64>().is_ok_and(|n| n >= 1)
}

fn is_safe_sort_key_pos(pos: &str) -> bool {
    if pos.is_empty() {
        return false;
    }
    let bytes = pos.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if !is_positive_ascii_uint(&pos[..i]) {
        return false;
    }
    if bytes.get(i) == Some(&b'.') {
        i += 1;
        let char_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if !is_positive_ascii_uint(&pos[char_start..i]) {
            return false;
        }
    }
    bytes[i..].iter().all(|b| {
        matches!(
            b,
            b'b' | b'd' | b'f' | b'g' | b'h' | b'i' | b'M' | b'n' | b'R' | b'r' | b'V'
        )
    })
}

fn is_safe_sort_keydef(s: &str) -> bool {
    if let Some((pos1, pos2)) = s.split_once(',') {
        !pos2.contains(',') && is_safe_sort_key_pos(pos1) && is_safe_sort_key_pos(pos2)
    } else {
        is_safe_sort_key_pos(s)
    }
}

fn is_safe_cut_list(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    s.split(',').all(|item| {
        if item.is_empty() {
            return false;
        }
        if let Some((start, end)) = item.split_once('-') {
            if end.contains('-') {
                return false;
            }
            match (start.is_empty(), end.is_empty()) {
                (true, true) => false,
                (true, false) => is_positive_ascii_uint(end),
                (false, true) => is_positive_ascii_uint(start),
                (false, false) => {
                    is_positive_ascii_uint(start)
                        && is_positive_ascii_uint(end)
                        && start.parse::<u64>().ok() <= end.parse::<u64>().ok()
                }
            }
        } else {
            is_positive_ascii_uint(item)
        }
    })
}

/// Validates a read-only `date +<format>` operand, capping `strftime` numeric field widths
/// (`<= 32` per directive and `<= 256` cumulative width budget) so padded directives like
/// `+%999999999Y` cannot trigger memory/output exhaustion.
fn is_safe_date_format(fmt: &str) -> bool {
    if !fmt.starts_with('+')
        || fmt.len() > 128
        || contains_forbidden_raw_shell_chars(fmt)
        || !fmt.bytes().all(|b| (0x20..=0x7e).contains(&b))
    {
        return false;
    }
    let bytes = &fmt.as_bytes()[1..];
    let mut i = 0usize;
    let mut total_width_budget = 0usize;
    while i < bytes.len() {
        if bytes[i] != b'%' {
            i += 1;
            continue;
        }
        i += 1;
        if i >= bytes.len() {
            return false;
        }
        if bytes[i] == b'%' {
            i += 1;
            continue;
        }
        while i < bytes.len() && matches!(bytes[i], b'-' | b'_' | b'0' | b'^' | b'#' | b'+') {
            i += 1;
        }
        let mut width = 0usize;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            width = width
                .saturating_mul(10)
                .saturating_add((bytes[i] - b'0') as usize);
            if width > 32 {
                return false;
            }
            i += 1;
        }
        total_width_budget = total_width_budget.saturating_add(width);
        if total_width_budget > 256 {
            return false;
        }
        let mut colons = 0usize;
        while i < bytes.len() && bytes[i] == b':' {
            colons += 1;
            if colons > 3 {
                return false;
            }
            i += 1;
        }
        if i + 1 < bytes.len()
            && matches!(bytes[i], b'E' | b'O')
            && bytes[i + 1].is_ascii_alphabetic()
        {
            i += 1;
        }
        if i >= bytes.len() || !bytes[i].is_ascii_alphabetic() {
            return false;
        }
        i += 1;
    }
    true
}

/// Fail-closed verifier for pre-tokenized shell argv slices (`Vec<String>` / `&[String]`)
/// permitting ONLY curated read-only inspection commands with explicit positive option allowlists
/// and strict path confinement within `ws_path` (resolving relative path operands against
/// `effective_cwd`).
fn is_safe_read_only_shell_argv_in_cwd(
    argv: &[String],
    ws_path: &Path,
    effective_cwd: &Path,
    allow_git_read_only: bool,
    receives_stdin_pipe: bool,
) -> bool {
    let Some(ws_str) = ws_path.to_str() else {
        return false;
    };
    if canonical_existing_workspace_root(Some(ws_str)).is_none() {
        return false;
    }
    if argv.is_empty() {
        return false;
    }

    for tok in argv {
        if tok.is_empty() || contains_always_forbidden_raw_shell_chars(tok) {
            return false;
        }
    }

    let program = argv[0].as_str();
    // Reject path-qualified binaries (e.g. `./ls`, `/bin/sh`) and whitespace-padded names.
    if program != program.trim() || program.contains('/') || program.contains('\\') {
        return false;
    }
    let program_lower = program.to_ascii_lowercase();
    if FORBIDDEN_READ_ONLY_SHELL_COMMANDS.contains(&program_lower.as_str()) {
        return false;
    }

    let args = &argv[1..];
    for arg in args {
        if token_arg_has_sensitive_value(arg, Some(ws_str)) {
            return false;
        }
    }

    // Reject `;`, `|`, `&` across all arguments of every command except the explicit
    // pattern/delimiter/character-set commands, which enforce `contains_forbidden_raw_shell_chars`
    // on all paths and non-pattern/non-delimiter tokens below.
    if !matches!(program, "grep" | "egrep" | "fgrep" | "rg" | "cut" | "tr")
        && args.iter().any(|a| contains_forbidden_raw_shell_chars(a))
    {
        return false;
    }

    match program {
        "pwd" => args
            .iter()
            .all(|a| matches!(a.as_str(), "-L" | "-P" | "--logical" | "--physical")),
        "whoami" => args.is_empty(),
        "id" => args.iter().all(|a| {
            matches!(
                a.as_str(),
                "--user" | "--group" | "--groups" | "--name" | "--real"
            ) || is_short_flag_cluster(a.as_str(), &['u', 'g', 'G', 'n', 'r'])
        }),
        "uname" => args.iter().all(|a| {
            matches!(
                a.as_str(),
                "--all"
                    | "--kernel-name"
                    | "--nodename"
                    | "--kernel-release"
                    | "--kernel-version"
                    | "--machine"
                    | "--processor"
                    | "--hardware-platform"
                    | "--operating-system"
            ) || is_short_flag_cluster(a.as_str(), &['a', 's', 'n', 'r', 'v', 'm', 'p', 'i', 'o'])
        }),
        "echo" => {
            // Allow optional leading `-n` / `-E` flags before non-`-`-prefixed literal text
            // arguments; reject escape-enabling flags (`-e`, `-ne`, `-en`), trailing flags,
            // overlong tokens/totals, Unicode control characters (including C1 controls), and any
            // forbidden raw shell characters.
            if args.len() > 64 {
                return false;
            }
            let mut saw_positional = false;
            let mut total_bytes = 0usize;
            for arg in args {
                let a = arg.as_str();
                total_bytes = total_bytes.saturating_add(a.len());
                if a.len() > 1024
                    || total_bytes > 4096
                    || contains_forbidden_raw_shell_chars(a)
                    || a.chars().any(|c| c.is_control() && c != '\t')
                {
                    return false;
                }
                if !saw_positional && matches!(a, "-n" | "-E") {
                    continue;
                }
                if a.starts_with('-') {
                    return false;
                }
                saw_positional = true;
            }
            true
        }
        "date" => {
            // Strict positive allowlist: POSIX/BSD `date` sets the system clock when given a
            // positional operand that does not start with `+`, and `-s`/`-f`/`-r`/`-d` can mutate
            // the clock or read/stat arbitrary files. Allow only curated read-only format flags
            // before at most one bounded printable-ASCII `+<format>` operand (no `--`, trailing
            // tokens, or huge `strftime` width padding directives).
            let mut saw_format = false;
            for arg in args {
                if saw_format {
                    return false;
                }
                let a = arg.as_str();
                if matches!(
                    a,
                    "-u" | "--utc"
                        | "--universal"
                        | "-R"
                        | "--rfc-email"
                        | "--rfc-2822"
                        | "-I"
                        | "--iso-8601"
                        | "--iso-8601=date"
                        | "--iso-8601=hours"
                        | "--iso-8601=minutes"
                        | "--iso-8601=seconds"
                        | "--iso-8601=ns"
                        | "--rfc-3339=date"
                        | "--rfc-3339=seconds"
                        | "--rfc-3339=ns"
                ) {
                    continue;
                }
                if is_safe_date_format(a) {
                    saw_format = true;
                    continue;
                }
                return false;
            }
            true
        }
        "which" => {
            let mut count = 0usize;
            for arg in args {
                let a = arg.as_str();
                if matches!(a, "-a" | "--all") {
                    continue;
                }
                if a.starts_with('-')
                    || a.starts_with('.')
                    || a.contains('/')
                    || a.contains('\\')
                    || !a.bytes().all(|b| {
                        b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'+' | b'-')
                    })
                {
                    return false;
                }
                count += 1;
            }
            count >= 1
        }
        "ls" => {
            let mut after_sep = false;
            let mut paths = 0usize;
            for arg in args {
                let a = arg.as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--all"
                            | "--almost-all"
                            | "--human-readable"
                            | "--recursive"
                            | "--reverse"
                            | "--directory"
                            | "--classify"
                            | "--no-group"
                            | "--numeric-uid-gid"
                            | "--color"
                            | "--color=auto"
                            | "--color=always"
                            | "--color=never"
                            | "--group-directories-first"
                            | "--full-time"
                            | "--sort=none"
                            | "--sort=size"
                            | "--sort=time"
                            | "--sort=version"
                            | "--sort=extension"
                    ) || is_short_flag_cluster(
                        a,
                        &[
                            'l', 'a', 'A', 'h', '1', 'r', 'S', 't', 'F', 'R', 'd', 'C', 'i', 'm',
                            'n', 'p', 'q', 's', 'u', 'U', 'X', 'v',
                        ],
                    );
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
            }
            true
        }
        "cat" => {
            let mut after_sep = false;
            let mut paths = 0usize;
            for arg in args {
                let a = arg.as_str();
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--number"
                            | "--number-nonblank"
                            | "--squeeze-blank"
                            | "--show-ends"
                            | "--show-tabs"
                            | "--show-all"
                            | "--show-nonprinting"
                    ) || is_short_flag_cluster(
                        a,
                        &['n', 'b', 'E', 'T', 's', 'v', 'A', 'e', 't'],
                    );
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
            }
            paths >= 1 || receives_stdin_pipe
        }
        "head" | "tail" => {
            let is_tail = program == "tail";
            let mut after_sep = false;
            let mut paths = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    i += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                // Reject obsolete `+`-prefixed legacy options before `--` so `tail +1f` /
                // `tail +f` cannot enable follow mode and standalone `tail +5` cannot read stdin.
                if a.starts_with('+') {
                    return false;
                }
                if matches!(a, "-n" | "--lines" | "-c" | "--bytes") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_safe_head_tail_count(val, is_tail) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(a, "-q" | "--quiet" | "--silent" | "-v" | "--verbose")
                        || a.strip_prefix('-')
                            .is_some_and(|v| is_safe_head_tail_count(v, false))
                        || a.strip_prefix("-n")
                            .is_some_and(|v| is_safe_head_tail_count(v, is_tail))
                        || a.strip_prefix("-c")
                            .is_some_and(|v| is_safe_head_tail_count(v, is_tail))
                        || a.strip_prefix("--lines=")
                            .is_some_and(|v| is_safe_head_tail_count(v, is_tail))
                        || a.strip_prefix("--bytes=")
                            .is_some_and(|v| is_safe_head_tail_count(v, is_tail));
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
                i += 1;
            }
            paths >= 1 || receives_stdin_pipe
        }
        "wc" => {
            let mut after_sep = false;
            let mut paths = 0usize;
            for arg in args {
                let a = arg.as_str();
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--lines" | "--words" | "--bytes" | "--chars" | "--max-line-length"
                    ) || is_short_flag_cluster(a, &['l', 'w', 'c', 'L', 'm']);
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
            }
            paths >= 1 || receives_stdin_pipe
        }
        "stat" => {
            let mut after_sep = false;
            let mut paths = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    i += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if matches!(a, "-c" | "--format" | "--printf") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.trim().is_empty() {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(a, "-t" | "--terse" | "-x")
                        || a.starts_with("--format=")
                        || a.starts_with("--printf=");
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
                i += 1;
            }
            paths >= 1
        }
        "file" => {
            let mut after_sep = false;
            let mut paths = 0usize;
            for arg in args {
                let a = arg.as_str();
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--brief"
                            | "--mime"
                            | "--mime-type"
                            | "--mime-encoding"
                            | "--no-pad"
                            | "--no-dereference"
                    ) || is_short_flag_cluster(a, &['b', 'i', 'I', 'N', 'h']);
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
            }
            paths >= 1
        }
        "tree" => {
            let mut after_sep = false;
            let mut paths = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    i += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if a == "-L" {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if matches!(a, "-I" | "-P") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.trim().is_empty() || is_sensitive_path_or_arg(val, Some(ws_str)) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(a, "--dirsfirst" | "--noreport" | "--gitignore" | "--prune")
                        || is_short_flag_cluster(
                            a,
                            &['d', 'f', 'i', 'D', 'F', 'p', 'h', 's', 'u', 'C', 'n', 'r'],
                        );
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
                i += 1;
            }
            true
        }
        "grep" | "egrep" | "fgrep" => {
            // Strictly non-recursive: disallow `-r`, `-R`, `--recursive`, `-S`, `-d`,
            // `--directories`, `--devices`, `-f`, `--file`, and require at least one explicit,
            // confined, non-sensitive, non-root file path operand (or piped stdin).
            let mut after_sep = false;
            let mut saw_explicit_pattern = false;
            let mut saw_positional_pattern = false;
            let mut path_count = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if !saw_explicit_pattern && !saw_positional_pattern {
                        saw_positional_pattern = true;
                    } else if !is_explicit_non_root_search_path(a, ws_path, effective_cwd) {
                        return false;
                    } else {
                        path_count += 1;
                    }
                    i += 1;
                    continue;
                }
                // Enforce strict POSIX option-before-operand ordering: once a positional
                // pattern or file path has been parsed without `--`, reject `--` and any
                // `-`-prefixed token so GNU and BSD/POSIX getopt cannot diverge or open
                // dash-prefixed filenames.
                if (saw_positional_pattern || path_count > 0) && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if matches!(a, "-e" | "--regexp") {
                    if saw_positional_pattern {
                        return false;
                    }
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.is_empty() {
                        return false;
                    }
                    saw_explicit_pattern = true;
                    i += 2;
                    continue;
                }
                if matches!(
                    a,
                    "-A" | "--after-context"
                        | "-B"
                        | "--before-context"
                        | "-C"
                        | "--context"
                        | "-m"
                        | "--max-count"
                ) {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    if let Some(val) = a.strip_prefix("--regexp=") {
                        if saw_positional_pattern || val.is_empty() {
                            return false;
                        }
                        saw_explicit_pattern = true;
                        i += 1;
                        continue;
                    }
                    let ok = matches!(
                        a,
                        "--line-number"
                            | "--ignore-case"
                            | "--fixed-strings"
                            | "--word-regexp"
                            | "--line-regexp"
                            | "--invert-match"
                            | "--files-with-matches"
                            | "--files-without-match"
                            | "--count"
                            | "--with-filename"
                            | "--no-filename"
                            | "--quiet"
                            | "--silent"
                            | "--extended-regexp"
                            | "--perl-regexp"
                            | "--only-matching"
                            | "--color=never"
                            | "--color=auto"
                            | "--color=always"
                            | "--binary-files=without-match"
                    ) || is_short_flag_cluster(
                        a,
                        &[
                            'n', 'i', 'w', 'x', 'F', 'E', 'P', 'v', 'l', 'L', 'c', 'H', 'h', 'q',
                            's', 'o', 'I',
                        ],
                    ) || a.strip_prefix("-A").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-B").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-C").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-m").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--after-context=")
                            .is_some_and(is_ascii_uint)
                        || a.strip_prefix("--before-context=")
                            .is_some_and(is_ascii_uint)
                        || a.strip_prefix("--context=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-count=").is_some_and(is_ascii_uint);
                    if !ok {
                        return false;
                    }
                } else if !saw_explicit_pattern && !saw_positional_pattern {
                    saw_positional_pattern = true;
                } else {
                    if !is_explicit_non_root_search_path(a, ws_path, effective_cwd) {
                        return false;
                    }
                    path_count += 1;
                }
                i += 1;
            }
            (saw_explicit_pattern || saw_positional_pattern)
                && (path_count >= 1 || receives_stdin_pipe)
        }
        "rg" => {
            // Strictly separate ripgrep verifier: disallow `-r`/`--replace`, `-u`/`--unrestricted`,
            // `--no-ignore*`, `--hidden`/`-.`, `-L`/`--follow`, `--pre`, `--pre-glob`, `-f`/`--file`,
            // validate `-g`/`--glob`/`--iglob` against `is_safe_rg_glob`, and require at least one
            // explicit, confined, non-root path operand (never omitted path or `.`).
            let mut after_sep = false;
            let mut saw_explicit_pattern = false;
            let mut saw_positional_pattern = false;
            let mut files_only = false;
            let mut path_count = 0usize;
            let mut i = 0usize;
            let is_safe_rg_type = |v: &str| {
                !v.is_empty()
                    && v.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            };
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if !files_only && !saw_explicit_pattern && !saw_positional_pattern {
                        saw_positional_pattern = true;
                    } else if !is_explicit_non_root_search_path(a, ws_path, effective_cwd) {
                        return false;
                    } else {
                        path_count += 1;
                    }
                    i += 1;
                    continue;
                }
                if (saw_positional_pattern || path_count > 0) && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if matches!(a, "-e" | "--regexp") {
                    if saw_positional_pattern {
                        return false;
                    }
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.is_empty() {
                        return false;
                    }
                    saw_explicit_pattern = true;
                    i += 2;
                    continue;
                }
                if matches!(
                    a,
                    "-A" | "--after-context"
                        | "-B"
                        | "--before-context"
                        | "-C"
                        | "--context"
                        | "-m"
                        | "--max-count"
                        | "--max-depth"
                        | "--max-columns"
                ) {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if matches!(a, "-t" | "--type" | "-T" | "--type-not") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_safe_rg_type(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if matches!(a, "-g" | "--glob" | "--iglob") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_safe_rg_glob(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    if a == "--files" {
                        if saw_positional_pattern {
                            return false;
                        }
                        files_only = true;
                        i += 1;
                        continue;
                    }
                    if let Some(val) = a.strip_prefix("--regexp=") {
                        if saw_positional_pattern || val.is_empty() {
                            return false;
                        }
                        saw_explicit_pattern = true;
                        i += 1;
                        continue;
                    }
                    let ok = matches!(
                        a,
                        "--line-number"
                            | "--no-line-number"
                            | "--ignore-case"
                            | "--smart-case"
                            | "--case-sensitive"
                            | "--fixed-strings"
                            | "--word-regexp"
                            | "--line-regexp"
                            | "--invert-match"
                            | "--files-with-matches"
                            | "--files-without-match"
                            | "--count"
                            | "--count-matches"
                            | "--with-filename"
                            | "--no-filename"
                            | "--no-heading"
                            | "--heading"
                            | "--quiet"
                            | "--silent"
                            | "--only-matching"
                            | "--color=never"
                            | "--color=auto"
                            | "--color=always"
                            | "--vimgrep"
                            | "--json"
                            | "--stats"
                            | "--multiline"
                            | "--sort=path"
                            | "--sortr=path"
                    ) || is_short_flag_cluster(
                        a,
                        &[
                            'n', 'N', 'i', 'S', 's', 'F', 'w', 'x', 'v', 'l', 'c', 'H', 'I', 'q',
                            'o', 'U',
                        ],
                    ) || a.strip_prefix("-A").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-B").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-C").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-m").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--after-context=")
                            .is_some_and(is_ascii_uint)
                        || a.strip_prefix("--before-context=")
                            .is_some_and(is_ascii_uint)
                        || a.strip_prefix("--context=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-count=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-depth=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-columns=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--type=").is_some_and(is_safe_rg_type)
                        || a.strip_prefix("--type-not=").is_some_and(is_safe_rg_type)
                        || a.strip_prefix("-g").is_some_and(is_safe_rg_glob)
                        || a.strip_prefix("--glob=").is_some_and(is_safe_rg_glob)
                        || a.strip_prefix("--iglob=").is_some_and(is_safe_rg_glob);
                    if !ok {
                        return false;
                    }
                } else if !files_only && !saw_explicit_pattern && !saw_positional_pattern {
                    saw_positional_pattern = true;
                } else {
                    if !is_explicit_non_root_search_path(a, ws_path, effective_cwd) {
                        return false;
                    }
                    path_count += 1;
                }
                i += 1;
            }
            if files_only {
                path_count >= 1
            } else {
                (saw_explicit_pattern || saw_positional_pattern)
                    && (path_count >= 1 || receives_stdin_pipe)
            }
        }
        "sort" => {
            // Strictly omit mutating/exec/resource-bypass flags (`-o`, `--output`,
            // `--compress-program`, `--files0-from`, `-T`, `--temporary-directory`,
            // `--random-source`, `-S`, `--buffer-size`, `--parallel`, `--batch-size`).
            let mut after_sep = false;
            let mut paths = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    i += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                // Reject legacy `+POS` key syntax before `--` so it cannot masquerade as a file.
                if a.starts_with('+') {
                    return false;
                }
                if matches!(a, "-k" | "--key") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_safe_sort_keydef(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if matches!(a, "-t" | "--field-separator") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.chars().count() != 1 {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--reverse"
                            | "--numeric-sort"
                            | "--unique"
                            | "--ignore-case"
                            | "--human-numeric-sort"
                            | "--version-sort"
                            | "--stable"
                            | "--check"
                            | "--dictionary-order"
                            | "--ignore-leading-blanks"
                            | "--ignore-nonprinting"
                    ) || is_short_flag_cluster(
                        a,
                        &[
                            'r', 'n', 'u', 'f', 'h', 'b', 'd', 'i', 'M', 'V', 's', 'c', 'C', 'g',
                            'R',
                        ],
                    ) || a.strip_prefix("-k").is_some_and(is_safe_sort_keydef)
                        || a.strip_prefix("--key=").is_some_and(is_safe_sort_keydef)
                        || a.strip_prefix("-t").is_some_and(|v| v.chars().count() == 1)
                        || a.strip_prefix("--field-separator=")
                            .is_some_and(|v| v.chars().count() == 1);
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
                i += 1;
            }
            paths >= 1 || receives_stdin_pipe
        }
        "uniq" => {
            // CRITICAL POSIX SAFETY: `uniq INPUT OUTPUT` writes to its 2nd positional operand.
            // Allow ONLY 0 paths when fed by a pipe, and ONLY 1 confined path when standalone.
            // Once the single allowed input path has been seen, reject ANY subsequent argument
            // (flags, `--`, or a 2nd operand) so non-permuting POSIX `getopt` implementations
            // can never open a trailing argument as an output file.
            let mut after_sep = false;
            let mut paths = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if paths > 0 {
                    return false;
                }
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    i += 1;
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                // Reject legacy `+N` skip syntax before `--` so standalone `uniq +1` cannot
                // read stdin under BSD/legacy-POSIX `uniq`.
                if a.starts_with('+') {
                    return false;
                }
                if matches!(
                    a,
                    "-f" | "--skip-fields" | "-s" | "--skip-chars" | "-w" | "--check-chars"
                ) {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--count" | "--repeated" | "--all-repeated" | "--ignore-case" | "--unique"
                    ) || is_short_flag_cluster(a, &['c', 'd', 'D', 'i', 'u'])
                        || a.strip_prefix("-f").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-s").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-w").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--skip-fields=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--skip-chars=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--check-chars=").is_some_and(is_ascii_uint);
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
                i += 1;
            }
            if receives_stdin_pipe {
                paths == 0
            } else {
                paths == 1
            }
        }
        "cut" => {
            let mut after_sep = false;
            let mut saw_selector = false;
            let mut paths = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    i += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if matches!(
                    a,
                    "-b" | "--bytes" | "-c" | "--characters" | "-f" | "--fields"
                ) {
                    if saw_selector {
                        return false;
                    }
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_safe_cut_list(val) {
                        return false;
                    }
                    saw_selector = true;
                    i += 2;
                    continue;
                }
                if matches!(a, "-d" | "--delimiter") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.chars().count() != 1 {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a == "--output-delimiter" {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.is_empty() {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    if let Some(val) = a
                        .strip_prefix("-b")
                        .or_else(|| a.strip_prefix("-c"))
                        .or_else(|| a.strip_prefix("-f"))
                        .or_else(|| a.strip_prefix("--bytes="))
                        .or_else(|| a.strip_prefix("--characters="))
                        .or_else(|| a.strip_prefix("--fields="))
                    {
                        if saw_selector || !is_safe_cut_list(val) {
                            return false;
                        }
                        saw_selector = true;
                        i += 1;
                        continue;
                    }
                    let ok = matches!(a, "--only-delimited" | "--complement")
                        || is_short_flag_cluster(a, &['s', 'n'])
                        || a.strip_prefix("-d").is_some_and(|v| v.chars().count() == 1)
                        || a.strip_prefix("--delimiter=")
                            .is_some_and(|v| v.chars().count() == 1)
                        || a.strip_prefix("--output-delimiter=")
                            .is_some_and(|v| !v.is_empty());
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
                i += 1;
            }
            saw_selector && (paths >= 1 || receives_stdin_pipe)
        }
        "tr" => {
            if !receives_stdin_pipe {
                return false;
            }
            let mut after_sep = false;
            let mut delete_mode = false;
            let mut squeeze_mode = false;
            let mut operands = 0usize;
            for arg in args {
                let a = arg.as_str();
                if after_sep {
                    if a.is_empty() {
                        return false;
                    }
                    operands += 1;
                    continue;
                }
                if operands > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    if a == "--delete" {
                        delete_mode = true;
                    } else if a == "--squeeze-repeats" {
                        squeeze_mode = true;
                    } else if matches!(a, "--complement" | "--truncate-set1") {
                        // Allowed standalone long flags.
                    } else if is_short_flag_cluster(a, &['c', 'C', 'd', 's', 't']) {
                        if a.contains('d') {
                            delete_mode = true;
                        }
                        if a.contains('s') {
                            squeeze_mode = true;
                        }
                    } else {
                        return false;
                    }
                } else {
                    if a.is_empty() {
                        return false;
                    }
                    operands += 1;
                }
            }
            match (delete_mode, squeeze_mode) {
                (false, false) => operands == 2,
                (true, false) => operands == 1,
                (true, true) => operands == 2,
                (false, true) => matches!(operands, 1 | 2),
            }
        }
        "find" => {
            let mut i = 0usize;
            // Optional leading `-P` (never follow symlinks); explicitly reject `-L`/`-H`.
            while i < args.len() && args[i] == "-P" {
                i += 1;
            }
            // Leading search paths before the first predicate/expression.
            while i < args.len() {
                let a = args[i].as_str();
                if a.starts_with('-') || a == "!" {
                    break;
                }
                if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                    return false;
                }
                i += 1;
            }
            // Strict positive predicate allowlist.
            while i < args.len() {
                let a = args[i].as_str();
                match a {
                    "-print" | "-print0" | "-ls" | "-empty" | "-readable" | "-not" | "!"
                    | "-and" | "-a" | "-or" | "-depth" | "-prune" | "-xdev" | "-mount" => {
                        i += 1;
                    }
                    "-name" | "-iname" | "-path" | "-ipath" | "-wholename" | "-iwholename"
                    | "-regex" | "-iregex" => {
                        let Some(val) = args.get(i + 1) else {
                            return false;
                        };
                        if val.trim().is_empty() || is_sensitive_path_or_arg(val, Some(ws_str)) {
                            return false;
                        }
                        i += 2;
                    }
                    "-type" => {
                        let Some(val) = args.get(i + 1) else {
                            return false;
                        };
                        if val.is_empty()
                            || !val
                                .split(',')
                                .all(|part| matches!(part, "f" | "d" | "l" | "p" | "s"))
                        {
                            return false;
                        }
                        i += 2;
                    }
                    "-maxdepth" | "-mindepth" => {
                        let Some(val) = args.get(i + 1) else {
                            return false;
                        };
                        if !is_ascii_uint(val) {
                            return false;
                        }
                        i += 2;
                    }
                    "-size" | "-mtime" | "-mmin" | "-ctime" | "-cmin" | "-atime" | "-amin" => {
                        let Some(val) = args.get(i + 1) else {
                            return false;
                        };
                        if !is_safe_find_numeric_arg(val) {
                            return false;
                        }
                        i += 2;
                    }
                    _ => return false,
                }
            }
            true
        }
        "git" => {
            allow_git_read_only && is_safe_git_read_only_argv_in_cwd(args, ws_path, effective_cwd)
        }
        _ => false,
    }
}

/// Fail-closed verifier for pre-tokenized shell argv slices (`Vec<String>` / `&[String]`)
/// permitting ONLY curated read-only inspection commands with explicit positive option allowlists
/// and strict path confinement within an existing `workspace_root` directory (always returning
/// `false` when `workspace_root` is `None`).
#[cfg(test)]
pub(crate) fn is_safe_read_only_shell_argv(argv: &[String], workspace_root: Option<&str>) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    if canonical_existing_workspace_root(Some(ws_str)).is_none() {
        return false;
    }
    let ws_path = Path::new(ws_str.trim());
    is_safe_read_only_shell_argv_in_cwd(argv, ws_path, ws_path, true, false)
}

fn is_shell_wrapper_binary(program: &str) -> bool {
    matches!(
        program,
        "/bin/bash" | "bash" | "/usr/bin/bash" | "/bin/sh" | "sh" | "/usr/bin/sh"
    )
}

fn is_single_level_shell_wrapper(argv: &[String], allow_login_shell_wrapper: bool) -> bool {
    let flag_allowed = argv
        .get(1)
        .is_some_and(|flag| flag == "-c" || (allow_login_shell_wrapper && flag == "-lc"));
    argv.len() == 3 && is_shell_wrapper_binary(argv[0].as_str()) && flag_allowed
}

fn is_safe_read_only_shell_segments_in_cwd(
    segments: &[(Vec<String>, bool)],
    ws_path: &Path,
    effective_cwd: &Path,
    allow_git_read_only: bool,
) -> bool {
    if segments.is_empty() || segments.len() > MAX_READ_ONLY_PIPELINE_SEGMENTS {
        return false;
    }
    segments.iter().all(|(seg_argv, receives_stdin_pipe)| {
        !seg_argv.is_empty()
            && !is_shell_wrapper_binary(seg_argv[0].as_str())
            && is_safe_read_only_shell_argv_in_cwd(
                seg_argv,
                ws_path,
                effective_cwd,
                allow_git_read_only,
                *receives_stdin_pipe,
            )
    })
}

#[cfg(test)]
fn is_safe_read_only_shell_command_in_cwd(
    command: &str,
    ws_path: &Path,
    effective_cwd: &Path,
) -> bool {
    let Some(segments) = split_read_only_shell_segments(command) else {
        return false;
    };
    is_safe_read_only_shell_segments_in_cwd(&segments, ws_path, effective_cwd, true)
}

/// Pure fail-closed verifier for single-string shell commands (including safe curated read-only
/// pipelines and chains via `|`, `&&`, `||`, `;`) permitting ONLY curated read-only inspection
/// commands without redirections, expansions, globs, backgrounding, nested shell wrappers, or
/// sensitive paths, strictly confined within an existing `workspace_root` directory (always
/// returning `false` when `workspace_root` is `None`).
#[cfg(test)]
pub(crate) fn is_safe_read_only_shell_command(command: &str, workspace_root: Option<&str>) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    if canonical_existing_workspace_root(Some(ws_str)).is_none() {
        return false;
    }
    let ws_path = Path::new(ws_str.trim());
    is_safe_read_only_shell_command_in_cwd(command, ws_path, ws_path)
}

/// Verifies a provider execute command JSON value (string or argv array), unwrapping at most ONE
/// top-level POSIX shell wrapper (`-c`, or `-lc` when `allow_login_shell_wrapper` is `true`) and
/// verifying every resulting pipeline/chain segment non-recursively.
///
/// Returns `Some(verified_segments)` containing `(argv, receives_stdin_pipe)` for every segment on
/// success, or `None` fail-closed.
fn verify_and_extract_read_only_command_segments_in_cwd(
    val: &Value,
    ws_path: &Path,
    effective_cwd: &Path,
    allow_login_shell_wrapper: bool,
    allow_git_read_only: bool,
) -> Option<Vec<(Vec<String>, bool)>> {
    match val {
        Value::String(s) => {
            let segments = split_read_only_shell_segments(s)?;
            if segments.len() == 1
                && is_single_level_shell_wrapper(&segments[0].0, allow_login_shell_wrapper)
            {
                let inner = segments[0].0[2].as_str();
                if inner.trim().is_empty() {
                    return None;
                }
                let inner_segments = split_read_only_shell_segments(inner)?;
                if !is_safe_read_only_shell_segments_in_cwd(
                    &inner_segments,
                    ws_path,
                    effective_cwd,
                    allow_git_read_only,
                ) {
                    return None;
                }
                return Some(inner_segments);
            }
            if !is_safe_read_only_shell_segments_in_cwd(
                &segments,
                ws_path,
                effective_cwd,
                allow_git_read_only,
            ) {
                return None;
            }
            Some(segments)
        }
        Value::Array(arr) if !arr.is_empty() => {
            let mut argv = Vec::with_capacity(arr.len());
            for item in arr {
                let s = item.as_str()?;
                argv.push(s.to_string());
            }
            if is_single_level_shell_wrapper(&argv, allow_login_shell_wrapper) {
                let inner = argv[2].as_str();
                if inner.trim().is_empty() {
                    return None;
                }
                let inner_segments = split_read_only_shell_segments(inner)?;
                if !is_safe_read_only_shell_segments_in_cwd(
                    &inner_segments,
                    ws_path,
                    effective_cwd,
                    allow_git_read_only,
                ) {
                    return None;
                }
                return Some(inner_segments);
            }
            // Non-wrapper JSON argv arrays are executed directly via execve (never split on
            // `|`/`&&`/`||`/`;`, which would be literal argv entries).
            if is_shell_wrapper_binary(argv[0].as_str())
                || !is_safe_read_only_shell_argv_in_cwd(
                    &argv,
                    ws_path,
                    effective_cwd,
                    allow_git_read_only,
                    false,
                )
            {
                return None;
            }
            Some(vec![(argv, false)])
        }
        _ => None,
    }
}

fn is_safe_read_only_command_value_in_cwd(
    val: &Value,
    ws_path: &Path,
    effective_cwd: &Path,
    allow_login_shell_wrapper: bool,
    allow_git_read_only: bool,
) -> bool {
    verify_and_extract_read_only_command_segments_in_cwd(
        val,
        ws_path,
        effective_cwd,
        allow_login_shell_wrapper,
        allow_git_read_only,
    )
    .is_some()
}

const CODEX_READ_ONLY_COMMAND_VALUE_KEYS: &[&str] = &["command", "cmd", "parsedCmd", "argv"];

const ACP_READ_ONLY_COMMAND_VALUE_KEYS: &[&str] =
    &["command", "cmd", "parsedCmd", "argv", "CommandLine"];

const CODEX_READ_ONLY_CWD_KEYS: &[&str] =
    &["cwd", "workingDirectory", "working_directory", "workdir"];

const ACP_READ_ONLY_CWD_KEYS: &[&str] = &[
    "cwd",
    "Cwd",
    "workingDirectory",
    "working_directory",
    "workdir",
];

/// Permissible non-null keys in Codex `item/commandExecution/requestApproval` payloads.
/// ACP/Antigravity-only execute keys (`CommandLine`, `Cwd`, `WaitMsBeforeAsync`,
/// `NotificationTimeoutSeconds`, `toolSummary`, `IsDaemon`) are intentionally EXCLUDED here so
/// Codex rejects them fail-closed.
/// `"rawInput"` and `"input"` are intentionally EXCLUDED here and permitted ONLY via
/// `extra_allowed` on top-level `params` so depth-2 nested payloads are always rejected
/// fail-closed.
const ALLOWED_CODEX_READ_ONLY_COMMAND_KEYS: &[&str] = &[
    "command",
    "cmd",
    "parsedCmd",
    "argv",
    "cwd",
    "workingDirectory",
    "working_directory",
    "workdir",
    "timeout",
    "timeoutMs",
    "timeout_ms",
    "description",
    "reason",
    "title",
    "kind",
    "name",
    "toolCallId",
    "callId",
    "id",
    "status",
    "locations",
];

/// Permissible non-null keys in ACP command/execute approval payloads.
/// Note: top-level `params.args` is permitted ONLY when absent or `Value::Null`; `toolCall.args`
/// is permitted ONLY on ACP `toolCall` objects when `null` or a JSON object validated identically
/// to `rawInput`. Any non-null `arguments`, `env`, `environment`, `shell`, `script`,
/// `commandLine`, `command_line`, `grantRoot`, `stdin`, `networkApprovalContext`, or unknown key
/// is rejected fail-closed. `"CommandLine"` is validated through the command verifier, `"Cwd"`
/// through strict cwd confinement, `"IsDaemon"` must be `false`/null, `"WaitMsBeforeAsync"` and
/// `"NotificationTimeoutSeconds"` must be non-negative integers/null, and `"toolSummary"` must be
/// a string/null.
/// `"rawInput"` and `"input"` are intentionally EXCLUDED here and permitted ONLY via
/// `extra_allowed` on top-level `params` and `toolCall` objects so depth-2 nested payloads are
/// always rejected fail-closed.
const ALLOWED_ACP_READ_ONLY_COMMAND_KEYS: &[&str] = &[
    "command",
    "cmd",
    "parsedCmd",
    "argv",
    "CommandLine",
    "cwd",
    "Cwd",
    "workingDirectory",
    "working_directory",
    "workdir",
    "timeout",
    "timeoutMs",
    "timeout_ms",
    "WaitMsBeforeAsync",
    "NotificationTimeoutSeconds",
    "toolSummary",
    "IsDaemon",
    "description",
    "reason",
    "title",
    "kind",
    "name",
    "toolCallId",
    "callId",
    "id",
    "status",
    "locations",
];

const ALLOWED_ACP_READ_SEARCH_KEYS: &[&str] = &[
    "path",
    "paths",
    "file_path",
    "filePath",
    "filepath",
    "target_file",
    "targetFile",
    "file",
    "files",
    "directory",
    "dir",
    "root",
    "search_path",
    "searchPath",
    "cwd",
    "workingDirectory",
    "working_directory",
    "workdir",
    "query",
    "pattern",
    "regex",
    "glob",
    "startLine",
    "endLine",
    "start_line",
    "end_line",
    "offset",
    "limit",
    "maxResults",
    "max_results",
    "line",
    "lines",
    "caseSensitive",
    "case_sensitive",
    "include",
    "exclude",
    "description",
    "reason",
    "title",
    "kind",
    "name",
    "toolName",
    "tool",
    "toolCallId",
    "callId",
    "id",
    "status",
    "locations",
];

const READ_ONLY_SINGLE_PATH_KEYS: &[&str] = &[
    "path",
    "file",
    "file_path",
    "filePath",
    "filepath",
    "target_file",
    "targetFile",
    "directory",
    "dir",
    "root",
    "search_path",
    "searchPath",
];

const READ_ONLY_LOCATION_EXTRA_KEYS: &[&str] = &[
    "line",
    "lines",
    "startLine",
    "endLine",
    "start_line",
    "end_line",
    "column",
    "col",
    "range",
    "cwd",
    "workingDirectory",
    "working_directory",
    "workdir",
];

fn extract_read_only_location_object_paths(
    loc_map: &serde_json::Map<String, Value>,
    ws_path: &Path,
    default_cwd: &Path,
    out_paths: &mut Vec<(String, PathBuf)>,
) -> bool {
    let mut loc_cwd: Option<PathBuf> = None;
    for key in ["cwd", "workingDirectory", "working_directory", "workdir"] {
        if let Some(val) = loc_map.get(key)
            && !val.is_null()
        {
            let Some(s) = val.as_str() else {
                return false;
            };
            let Some(dir) = resolve_confined_existing_dir(s, ws_path, ws_path) else {
                return false;
            };
            let Ok(canon_dir) = std::fs::canonicalize(&dir) else {
                return false;
            };
            match &loc_cwd {
                None => loc_cwd = Some(dir),
                Some(prev) => {
                    let Ok(prev_canon) = std::fs::canonicalize(prev) else {
                        return false;
                    };
                    if prev_canon != canon_dir {
                        return false;
                    }
                }
            }
        }
    }
    let effective_loc_cwd = loc_cwd.unwrap_or_else(|| default_cwd.to_path_buf());
    let mut found_path = false;
    for (k, v) in loc_map {
        if v.is_null() {
            continue;
        }
        if READ_ONLY_SINGLE_PATH_KEYS.contains(&k.as_str()) {
            let Some(s) = v.as_str() else {
                return false;
            };
            if s.is_empty() || s != s.trim() {
                return false;
            }
            out_paths.push((s.to_string(), effective_loc_cwd.clone()));
            found_path = true;
        } else if !READ_ONLY_LOCATION_EXTRA_KEYS.contains(&k.as_str()) {
            return false;
        }
    }
    found_path
}

/// Uniformly extracts ALL declared path/directory/file/location operands across ALL containers
/// (`params`, `tool_calls`, `params.rawInput`, `params.input`, `toolCall.rawInput`,
/// `toolCall.input`), failing closed on non-string/invalid shapes, empty strings, or
/// leading/trailing whitespace without silently trimming POSIX filenames.
fn extract_read_only_container_paths(
    containers: &[&Value],
    ws_path: &Path,
    effective_cwd: &Path,
) -> Option<Vec<(String, PathBuf)>> {
    let mut paths = Vec::new();
    for container in containers {
        let map = container.as_object()?;
        if let Some(kind_val) = map.get("kind")
            && !kind_val.is_null()
            && !kind_val.is_string()
        {
            return None;
        }
        for key in READ_ONLY_SINGLE_PATH_KEYS {
            if let Some(val) = map.get(*key)
                && !val.is_null()
            {
                let s = val.as_str()?;
                if s.is_empty() || s != s.trim() {
                    return None;
                }
                paths.push((s.to_string(), effective_cwd.to_path_buf()));
            }
        }
        for batch_key in ["files", "paths"] {
            if let Some(val) = map.get(batch_key)
                && !val.is_null()
            {
                match val {
                    Value::String(s) => {
                        if s.is_empty() || s != s.trim() {
                            return None;
                        }
                        paths.push((s.clone(), effective_cwd.to_path_buf()));
                    }
                    Value::Array(arr) => {
                        for elem in arr {
                            match elem {
                                Value::String(s) => {
                                    if s.is_empty() || s != s.trim() {
                                        return None;
                                    }
                                    paths.push((s.clone(), effective_cwd.to_path_buf()));
                                }
                                Value::Object(obj) => {
                                    if !extract_read_only_location_object_paths(
                                        obj,
                                        ws_path,
                                        effective_cwd,
                                        &mut paths,
                                    ) {
                                        return None;
                                    }
                                }
                                _ => return None,
                            }
                        }
                    }
                    _ => return None,
                }
            }
        }
        if let Some(locs) = map.get("locations")
            && !locs.is_null()
        {
            match locs {
                Value::String(s) => {
                    if s.is_empty() || s != s.trim() {
                        return None;
                    }
                    paths.push((s.clone(), effective_cwd.to_path_buf()));
                }
                Value::Array(arr) => {
                    for elem in arr {
                        match elem {
                            Value::String(s) => {
                                if s.is_empty() || s != s.trim() {
                                    return None;
                                }
                                paths.push((s.clone(), effective_cwd.to_path_buf()));
                            }
                            Value::Object(obj) => {
                                if !extract_read_only_location_object_paths(
                                    obj,
                                    ws_path,
                                    effective_cwd,
                                    &mut paths,
                                ) {
                                    return None;
                                }
                            }
                            _ => return None,
                        }
                    }
                }
                Value::Object(obj) => {
                    if !extract_read_only_location_object_paths(
                        obj,
                        ws_path,
                        effective_cwd,
                        &mut paths,
                    ) {
                        return None;
                    }
                }
                _ => return None,
            }
        }
    }
    Some(paths)
}

fn validate_read_only_search_globs(containers: &[&Value]) -> bool {
    for container in containers {
        let Some(map) = container.as_object() else {
            return false;
        };
        for key in ["glob", "include"] {
            let Some(val) = map.get(key) else {
                continue;
            };
            if val.is_null() {
                continue;
            }
            match val {
                Value::String(s) => {
                    if s.is_empty() || s != s.trim() || !is_safe_rg_glob(s) {
                        return false;
                    }
                }
                Value::Array(arr) => {
                    for elem in arr {
                        let Some(s) = elem.as_str() else {
                            return false;
                        };
                        if s.is_empty() || s != s.trim() || !is_safe_rg_glob(s) {
                            return false;
                        }
                    }
                }
                _ => return false,
            }
        }
    }
    true
}

fn object_non_null_keys_allowed(
    obj: &serde_json::Map<String, Value>,
    allowed: &[&str],
    extra_allowed: &[&str],
) -> bool {
    for (k, v) in obj {
        if v.is_null() {
            continue;
        }
        if !allowed.contains(&k.as_str()) && !extra_allowed.contains(&k.as_str()) {
            return false;
        }
    }
    true
}

/// Resolves any declared cwd key in `cwd_keys` across `containers` strictly inside `ws_path`,
/// rejecting symlinks/escapes, non-existent directories, or conflicting multi-container cwds.
/// Defaults to `ws_path` when no cwd key is declared.
fn resolve_declared_payload_cwd(
    containers: &[&Value],
    ws_path: &Path,
    cwd_keys: &[&str],
) -> Option<PathBuf> {
    let mut resolved: Option<(PathBuf, PathBuf)> = None;
    for container in containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for key in cwd_keys {
            if let Some(val) = map.get(*key)
                && !val.is_null()
            {
                let cwd_str = val.as_str()?;
                let dir = resolve_confined_existing_dir(cwd_str, ws_path, ws_path)?;
                let canon_dir = std::fs::canonicalize(&dir).ok()?;
                match &resolved {
                    None => resolved = Some((dir, canon_dir)),
                    Some((_, prev_canon)) if *prev_canon == canon_dir => {}
                    Some(_) => return None,
                }
            }
        }
    }
    match resolved {
        Some((dir, _)) => Some(dir),
        None => normalize_absolute_lexical_path(ws_path),
    }
}

/// Validates ACP harness-specific execute metadata keys (`WaitMsBeforeAsync`,
/// `NotificationTimeoutSeconds`, `toolSummary`, `IsDaemon`) across all containers.
/// Fails closed if `IsDaemon` is `true` or non-boolean, if timeout fields are negative/non-integer,
/// or if `toolSummary` is not a string.
fn validate_read_only_command_metadata_values(containers: &[&Value]) -> bool {
    for container in containers {
        let Some(map) = container.as_object() else {
            return false;
        };
        for key in ["WaitMsBeforeAsync", "NotificationTimeoutSeconds"] {
            if let Some(val) = map.get(key)
                && !val.is_null()
                && val.as_u64().is_none()
            {
                return false;
            }
        }
        if let Some(val) = map.get("toolSummary")
            && !val.is_null()
            && !val.is_string()
        {
            return false;
        }
        if let Some(val) = map.get("IsDaemon")
            && !val.is_null()
            && !matches!(val, Value::Bool(false))
        {
            return false;
        }
    }
    true
}

fn validate_codex_execpolicy_amendment(
    val: &Value,
    ws_path: &Path,
    effective_cwd: &Path,
    allow_git_read_only: bool,
) -> bool {
    let Some(arr) = val.as_array() else {
        return false;
    };
    if arr.is_empty() {
        return false;
    }
    let mut argv = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(s) = item.as_str() else {
            return false;
        };
        argv.push(s.to_string());
    }
    is_safe_read_only_shell_argv_in_cwd(&argv, ws_path, effective_cwd, allow_git_read_only, false)
}

fn is_safe_codex_command_action_command(
    cmd_val: &Value,
    ws_path: &Path,
    effective_cwd: &Path,
    allow_login_shell_wrapper: bool,
    allow_git_read_only: bool,
    verified_piped_segment_argvs: &[Vec<String>],
) -> bool {
    if is_safe_read_only_command_value_in_cwd(
        cmd_val,
        ws_path,
        effective_cwd,
        allow_login_shell_wrapper,
        allow_git_read_only,
    ) {
        return true;
    }
    if verified_piped_segment_argvs.is_empty() {
        return false;
    }
    let parsed_single_argv: Option<Vec<String>> = match cmd_val {
        Value::String(s) => parse_posix_tokens_inner(s, true),
        Value::Array(arr) if !arr.is_empty() => arr
            .iter()
            .map(|item| item.as_str().map(str::to_string))
            .collect(),
        _ => None,
    };
    parsed_single_argv.is_some_and(|argv| {
        verified_piped_segment_argvs
            .iter()
            .any(|verified| verified == &argv)
    })
}

#[allow(clippy::too_many_arguments)]
fn validate_codex_top_level_metadata(
    map: &serde_json::Map<String, Value>,
    ws_path: &Path,
    effective_cwd: &Path,
    expected_thread_id: Option<&str>,
    expected_turn_id: Option<&str>,
    allow_login_shell_wrapper: bool,
    allow_git_read_only: bool,
    verified_piped_segment_argvs: &[Vec<String>],
) -> bool {
    let Some(ws_str) = ws_path.to_str() else {
        return false;
    };
    if let Some(val) = map.get("threadId")
        && !val.is_null()
    {
        let Some(tid) = val.as_str() else {
            return false;
        };
        if tid.trim().is_empty() {
            return false;
        }
        if let Some(exp) = expected_thread_id
            && tid != exp
        {
            return false;
        }
    } else if expected_thread_id.is_some() {
        return false;
    }
    if let Some(val) = map.get("turnId")
        && !val.is_null()
    {
        let Some(tid) = val.as_str() else {
            return false;
        };
        if tid.trim().is_empty() {
            return false;
        }
        if let Some(exp) = expected_turn_id
            && tid != exp
        {
            return false;
        }
    } else if expected_turn_id.is_some() {
        return false;
    }
    if let Some(val) = map.get("startedAtMs")
        && !val.is_null()
        && val.as_u64().is_none()
    {
        return false;
    }
    if let Some(val) = map.get("environmentId")
        && !val.is_null()
    {
        let Some(env_id) = val.as_str() else {
            return false;
        };
        if env_id != "local" {
            return false;
        }
    }
    if let Some(val) = map.get("proposedExecpolicyAmendment")
        && !val.is_null()
        && !validate_codex_execpolicy_amendment(val, ws_path, effective_cwd, allow_git_read_only)
    {
        return false;
    }
    if let Some(val) = map.get("availableDecisions")
        && !val.is_null()
    {
        let Some(arr) = val.as_array() else {
            return false;
        };
        if arr.is_empty() {
            return false;
        }
        let mut has_accept = false;
        for item in arr {
            match item {
                Value::String(s)
                    if matches!(
                        s.as_str(),
                        "accept" | "acceptForSession" | "decline" | "cancel"
                    ) =>
                {
                    if s == "accept" {
                        has_accept = true;
                    }
                }
                Value::Object(obj) if obj.len() == 1 => {
                    let Some(amend_obj) = obj
                        .get("acceptWithExecpolicyAmendment")
                        .and_then(Value::as_object)
                    else {
                        return false;
                    };
                    if amend_obj.len() != 1 {
                        return false;
                    }
                    let Some(amend_val) = amend_obj.get("execpolicy_amendment") else {
                        return false;
                    };
                    if !validate_codex_execpolicy_amendment(
                        amend_val,
                        ws_path,
                        effective_cwd,
                        allow_git_read_only,
                    ) {
                        return false;
                    }
                }
                _ => return false,
            }
        }
        if !has_accept {
            return false;
        }
    }
    if let Some(val) = map.get("commandActions")
        && !val.is_null()
    {
        let Some(arr) = val.as_array() else {
            return false;
        };
        for item in arr {
            if contains_whitespace_padded_key(item) {
                return false;
            }
            let Some(action_map) = item.as_object() else {
                return false;
            };
            if !action_map
                .keys()
                .all(|k| matches!(k.as_str(), "type" | "command" | "path" | "name" | "query"))
            {
                return false;
            }
            let Some(action_type) = action_map.get("type").and_then(Value::as_str) else {
                return false;
            };
            match action_type {
                "listFiles" | "read" | "search" => {
                    if let Some(cmd_val) = action_map.get("command")
                        && !cmd_val.is_null()
                        && !is_safe_codex_command_action_command(
                            cmd_val,
                            ws_path,
                            effective_cwd,
                            allow_login_shell_wrapper,
                            allow_git_read_only,
                            verified_piped_segment_argvs,
                        )
                    {
                        return false;
                    }
                    if let Some(path_val) = action_map.get("path")
                        && !path_val.is_null()
                    {
                        let Some(p) = path_val.as_str() else {
                            return false;
                        };
                        if !is_confined_read_only_path_in_cwd(p, ws_path, effective_cwd) {
                            return false;
                        }
                    }
                    for text_key in ["name", "query"] {
                        if let Some(text_val) = action_map.get(text_key)
                            && !text_val.is_null()
                        {
                            let Some(s) = text_val.as_str() else {
                                return false;
                            };
                            if is_sensitive_path_or_arg(s, Some(ws_str)) {
                                return false;
                            }
                        }
                    }
                }
                "unknown" => {
                    if ["path", "name", "query"]
                        .iter()
                        .any(|k| action_map.get(*k).is_some_and(|v| !v.is_null()))
                    {
                        return false;
                    }
                    let Some(cmd_val) = action_map.get("command").filter(|v| !v.is_null()) else {
                        return false;
                    };
                    if !is_safe_codex_command_action_command(
                        cmd_val,
                        ws_path,
                        effective_cwd,
                        allow_login_shell_wrapper,
                        allow_git_read_only,
                        verified_piped_segment_argvs,
                    ) {
                        return false;
                    }
                }
                _ => return false,
            }
        }
    }
    true
}

fn json_value_contains_sensitive_string(val: &Value, workspace_root: Option<&str>) -> bool {
    match val {
        Value::String(s) => is_sensitive_path_or_arg(s, workspace_root),
        Value::Array(arr) => arr
            .iter()
            .any(|v| json_value_contains_sensitive_string(v, workspace_root)),
        Value::Object(map) => map
            .values()
            .any(|v| json_value_contains_sensitive_string(v, workspace_root)),
        _ => false,
    }
}

fn tool_name_looks_like_mcp(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    lower == "call_mcp_tool"
        || lower == "dispatch"
        || lower.starts_with("mcp_")
        || lower.starts_with("mcp:")
        || lower.starts_with("mcp-")
        || lower.starts_with("mcp/")
        || lower.starts_with("dispatch-")
        || lower.starts_with("dispatch_")
        || lower.starts_with("dispatch:")
        || lower.starts_with("dispatch/")
        || lower.contains("mcp")
}

fn title_looks_like_mcp(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    lower == "call_mcp_tool"
        || lower.contains("call_mcp_tool")
        || lower.starts_with("mcp")
        || lower.contains("mcp_")
        || lower.contains("mcp:")
        || lower.contains("mcp/")
        || lower.contains(" mcp ")
        || lower.ends_with(" mcp")
        || lower.starts_with("dispatch:")
        || lower.starts_with("dispatch-")
        || lower.starts_with("dispatch_")
        || lower.starts_with("dispatch/")
        || lower.contains("dispatch-mcp")
        || lower.contains("dispatch_mcp")
}

/// Fail-closed verifier for ACP `session/request_permission` requests permitting ONLY verified
/// native safe read-only file/search inspection or curated read-only inspection commands strictly
/// confined within an existing `workspace_root` directory (always returns `false` when
/// `workspace_root` is `None`).
///
/// Mutually exclusive with MCP-shaped requests: any request that looks like an MCP tool call is
/// unconditionally rejected here so unverified MCP requests always escalate to `approval_bridge`.
/// Read-only `git` inspection commands are permitted ONLY when `allow_git_read_only` is `true`
/// (i.e. when the ACP harness was launched with isolated Git configuration).
fn is_safe_read_only_acp_permission_request_with_git_policy(
    params: &Value,
    tool_kind: &str,
    _runtime_kind: RuntimeKind,
    workspace_root: Option<&str>,
    allow_git_read_only: bool,
) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    if canonical_existing_workspace_root(Some(ws_str)).is_none() {
        return false;
    }
    let ws_path = Path::new(ws_str.trim());

    if contains_whitespace_padded_key(params) || acp_permission_looks_like_mcp(params, tool_kind) {
        return false;
    }
    let Some(params_map) = params.as_object() else {
        return false;
    };
    let tc_val = params.get("toolCall");
    if tc_val.is_some_and(Value::is_array) {
        return false;
    }
    let mut tool_calls = Vec::new();
    collect_object_values(tc_val, &mut tool_calls);
    if tool_calls.is_empty() {
        return false;
    }

    let lower_kind = tool_kind.trim().to_ascii_lowercase();
    // Explicitly reject mutating and non-inspection tool kinds fail-closed.
    if !matches!(
        lower_kind.as_str(),
        "read" | "search" | "execute" | "terminal" | "command" | "shell" | "run_command"
    ) {
        return false;
    }

    // Reject ANY non-null `args` on top-level params. On `toolCall` objects ONLY, permit
    // `sessionUpdate` (`"tool_call"` | `"tool_call_update"`), `content` (null or `[]`), and
    // `args` ONLY when null or a JSON object (never an array or primitive), validating
    // `toolCall.args` identically to `rawInput`/`input`.
    if params_map.get("args").is_some_and(|v| !v.is_null()) {
        return false;
    }

    let mut normalized_inputs: Vec<Value> = Vec::new();
    for tc in &tool_calls {
        if let Some(su) = tc.get("sessionUpdate")
            && !su.is_null()
            && !matches!(su.as_str(), Some("tool_call" | "tool_call_update"))
        {
            return false;
        }
        if let Some(content) = tc.get("content")
            && !content.is_null()
            && !content.as_array().is_some_and(Vec::is_empty)
        {
            return false;
        }
        if let Some(args_val) = tc.get("args")
            && !args_val.is_null()
        {
            if !args_val.is_object() || contains_whitespace_padded_key(args_val) {
                return false;
            }
            normalized_inputs.push(args_val.clone());
        }
    }
    for container in std::iter::once(params).chain(tool_calls.iter().copied()) {
        for input_key in ["rawInput", "input"] {
            let Some(raw_val) = container.get(input_key) else {
                continue;
            };
            if raw_val.is_null() {
                continue;
            }
            let (objs, had_err) = normalize_acp_raw_input_objects(Some(raw_val));
            if had_err || objs.is_empty() {
                return false;
            }
            for obj in objs {
                if contains_whitespace_padded_key(&obj) {
                    return false;
                }
                normalized_inputs.push(obj);
            }
        }
    }

    let mut containers: Vec<&Value> =
        Vec::with_capacity(1 + tool_calls.len() + normalized_inputs.len());
    containers.push(params);
    containers.extend(tool_calls.iter().copied());
    containers.extend(normalized_inputs.iter());

    // Collect any declared tool names across ALL containers (`params`, `toolCall`,
    // `params.rawInput`, `params.input`, `toolCall.rawInput`, `toolCall.input`) so spoofed or
    // unknown tool names cannot piggyback on `kind: "read"` / `"search"` / `"execute"`.
    let mut declared_tool_names: Vec<String> = Vec::new();
    for container in &containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for key in ["toolName", "name", "tool", "ToolName", "tool_name"] {
            if let Some(val) = map.get(key)
                && !val.is_null()
            {
                let Some(name_str) = val.as_str() else {
                    return false;
                };
                let trimmed = name_str.trim();
                if !trimmed.is_empty() {
                    declared_tool_names.push(trimmed.to_ascii_lowercase());
                }
            }
        }
    }

    // Branch 1: Native Read or Search tool kinds (strict key allowlist, no command keys, and
    // BOTH `read` and `search` MUST declare at least one explicit confined path).
    if matches!(lower_kind.as_str(), "read" | "search") {
        if declared_tool_names
            .iter()
            .any(|n| !ALLOWED_NATIVE_READ_SEARCH_TOOL_NAMES.contains(&n.as_str()))
        {
            return false;
        }
        if !object_non_null_keys_allowed(
            params_map,
            ALLOWED_ACP_READ_SEARCH_KEYS,
            &["sessionId", "toolCall", "options", "rawInput", "input"],
        ) {
            return false;
        }
        for tc in &tool_calls {
            let Some(tc_map) = tc.as_object() else {
                return false;
            };
            if !object_non_null_keys_allowed(
                tc_map,
                ALLOWED_ACP_READ_SEARCH_KEYS,
                &["rawInput", "input", "args", "sessionUpdate", "content"],
            ) {
                return false;
            }
        }
        for raw_in in &normalized_inputs {
            let Some(in_map) = raw_in.as_object() else {
                return false;
            };
            if !object_non_null_keys_allowed(in_map, ALLOWED_ACP_READ_SEARCH_KEYS, &[]) {
                return false;
            }
            if json_value_contains_sensitive_string(raw_in, Some(ws_str)) {
                return false;
            }
        }

        if !validate_read_only_search_globs(&containers) {
            return false;
        }

        let Some(effective_cwd) =
            resolve_declared_payload_cwd(&containers, ws_path, CODEX_READ_ONLY_CWD_KEYS)
        else {
            return false;
        };

        let Some(extracted_paths) =
            extract_read_only_container_paths(&containers, ws_path, &effective_cwd)
        else {
            return false;
        };

        // BOTH native `read` and `search` MUST declare at least one explicit confined path
        // (never auto-approve pathless `search` / `codebase_search`). Enforce `is_search` rules
        // whenever `kind == "search"` OR a search tool name / search input key appears under
        // `kind == "read"`.
        if extracted_paths.is_empty() {
            return false;
        }
        const SEARCH_TOOL_NAMES: &[&str] = &[
            "grep",
            "grep_search",
            "rg",
            "ripgrep",
            "find",
            "find_files",
            "find_by_name",
            "glob",
            "search",
            "search_files",
            "codebase_search",
            "file_search",
            "text_search",
        ];
        const SEARCH_INPUT_KEYS: &[&str] =
            &["query", "pattern", "regex", "glob", "include", "exclude"];
        let has_search_tool_name = declared_tool_names
            .iter()
            .any(|n| SEARCH_TOOL_NAMES.contains(&n.as_str()));
        let has_search_key = containers.iter().any(|container| {
            container.as_object().is_some_and(|map| {
                map.iter().any(|(k, v)| {
                    !v.is_null()
                        && SEARCH_INPUT_KEYS.contains(&k.trim().to_ascii_lowercase().as_str())
                })
            })
        });
        let is_search = lower_kind == "search" || has_search_tool_name || has_search_key;
        for (p, p_cwd) in &extracted_paths {
            if is_search {
                if !is_explicit_non_root_search_path(p, ws_path, p_cwd) {
                    return false;
                }
            } else if !is_confined_read_only_path_in_cwd(p, ws_path, p_cwd) {
                return false;
            }
        }
        return true;
    }

    // Branch 2: Native Execute / terminal / command-bearing request with strict positive payload
    // key allowlist and declared-cwd-aware command verification.
    if declared_tool_names
        .iter()
        .any(|n| !ALLOWED_NATIVE_EXECUTE_TOOL_NAMES.contains(&n.as_str()))
    {
        return false;
    }
    if !object_non_null_keys_allowed(
        params_map,
        ALLOWED_ACP_READ_ONLY_COMMAND_KEYS,
        &["sessionId", "toolCall", "options", "rawInput", "input"],
    ) {
        return false;
    }
    for tc in &tool_calls {
        let Some(tc_map) = tc.as_object() else {
            return false;
        };
        if !object_non_null_keys_allowed(
            tc_map,
            ALLOWED_ACP_READ_ONLY_COMMAND_KEYS,
            &[
                "toolName",
                "tool",
                "rawInput",
                "input",
                "args",
                "sessionUpdate",
                "content",
            ],
        ) {
            return false;
        }
    }
    for raw_in in &normalized_inputs {
        let Some(in_map) = raw_in.as_object() else {
            return false;
        };
        if !object_non_null_keys_allowed(in_map, ALLOWED_ACP_READ_ONLY_COMMAND_KEYS, &[]) {
            return false;
        }
    }

    if !validate_read_only_command_metadata_values(&containers) {
        return false;
    }

    let Some(effective_cwd) =
        resolve_declared_payload_cwd(&containers, ws_path, ACP_READ_ONLY_CWD_KEYS)
    else {
        return false;
    };

    let mut found_command = false;
    for container in &containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = map.get(*key)
                && !val.is_null()
            {
                if !is_safe_read_only_command_value_in_cwd(
                    val,
                    ws_path,
                    &effective_cwd,
                    false,
                    allow_git_read_only,
                ) {
                    return false;
                }
                found_command = true;
            }
        }
    }
    if !found_command {
        return false;
    }

    // Uniformly verify any declared paths/locations across ALL containers remain non-sensitive and
    // workspace-confined under `effective_cwd`.
    let Some(extracted_paths) =
        extract_read_only_container_paths(&containers, ws_path, &effective_cwd)
    else {
        return false;
    };
    for (p, p_cwd) in &extracted_paths {
        if !is_confined_read_only_path_in_cwd(p, ws_path, p_cwd) {
            return false;
        }
    }
    true
}

#[cfg(test)]
fn is_safe_read_only_acp_permission_request(
    params: &Value,
    tool_kind: &str,
    runtime_kind: RuntimeKind,
    workspace_root: Option<&str>,
) -> bool {
    is_safe_read_only_acp_permission_request_with_git_policy(
        params,
        tool_kind,
        runtime_kind,
        workspace_root,
        true,
    )
}

const MAX_TRACKED_CURSOR_TOOL_CALLS: usize = 256;
const MAX_RETIRED_CURSOR_TOOL_CALLS: usize = 4096;

const CURSOR_STRUCTURED_COMMAND_OR_INPUT_KEYS: &[&str] = &[
    "rawInput",
    "input",
    "args",
    "command",
    "cmd",
    "parsedCmd",
    "argv",
    "CommandLine",
];

#[derive(Debug, Clone)]
struct CursorTrackedToolCall {
    kind: String,
    title: Option<String>,
    raw_input: Option<Value>,
    locations: Option<Value>,
}

#[derive(Default)]
struct CursorTrackedToolCalls {
    entries: HashMap<String, Option<CursorTrackedToolCall>>,
    overflowed: bool,
    retired_ids: HashSet<String>,
    retired_overflowed: bool,
}

fn retire_cursor_tool_call_id(tracked: &mut CursorTrackedToolCalls, tool_call_id: &str) {
    tracked.entries.remove(tool_call_id);
    if !tracked.retired_ids.contains(tool_call_id) {
        if tracked.retired_ids.len() < MAX_RETIRED_CURSOR_TOOL_CALLS {
            tracked.retired_ids.insert(tool_call_id.to_string());
        } else {
            tracked.retired_overflowed = true;
        }
    }
}

fn take_and_retire_cursor_tool_call(
    tracked: &mut CursorTrackedToolCalls,
    tool_call_id: &str,
) -> Option<CursorTrackedToolCall> {
    let slot = tracked.entries.remove(tool_call_id)?;
    retire_cursor_tool_call_id(tracked, tool_call_id);
    slot
}

fn retire_all_cursor_tool_calls(tracked: &mut CursorTrackedToolCalls) {
    let remaining_ids: Vec<String> = tracked.entries.keys().cloned().collect();
    for tool_call_id in remaining_ids {
        retire_cursor_tool_call_id(tracked, &tool_call_id);
    }
}

fn retire_cursor_permission_request_tool_calls(
    params: &Value,
    expected_session_id: &str,
    tracked: &mut CursorTrackedToolCalls,
) {
    let has_padded_keys = contains_whitespace_padded_key(params);
    let trimmed_owned = has_padded_keys.then(|| trim_json_keys_merging_collisions(params));
    let params_view = trimmed_owned.as_ref().unwrap_or(params);
    let Some(params_map) = params_view.as_object() else {
        return;
    };
    if let Some(sid_val) = params_map.get("sessionId").filter(|v| !v.is_null())
        && sid_val.as_str() != Some(expected_session_id)
    {
        return;
    }
    let mut ids = Vec::new();
    collect_exact_tool_call_ids(params_map.get("toolCallId"), &mut ids);
    if let Some(tc_val) = params_map.get("toolCall") {
        let mut tc_objs = Vec::new();
        collect_object_values(Some(tc_val), &mut tc_objs);
        for obj in tc_objs {
            collect_exact_tool_call_ids(obj.get("toolCallId"), &mut ids);
        }
    }
    for id in ids {
        retire_cursor_tool_call_id(tracked, &id);
    }
}

fn is_cursor_execute_like_kind(kind: &str) -> bool {
    matches!(
        kind.trim().to_ascii_lowercase().as_str(),
        "execute" | "terminal" | "command" | "shell" | "run_command"
    )
}

fn is_cursor_mcp_like_kind(kind_lower: &str) -> bool {
    matches!(kind_lower, "" | "other" | "mcp" | "tool" | "mcp_tool")
}

fn is_cursor_generic_mcp_placeholder_title(title: &str) -> bool {
    title.trim().eq_ignore_ascii_case("mcp: tool")
}

/// Returns `true` ONLY when `val` is a non-empty trimmed string or a non-empty array whose every
/// element is a string with at least one non-empty trimmed element. Fails closed (`false`) on JSON
/// objects, numbers, booleans, empty strings, empty arrays, and arrays containing non-string items.
fn is_strict_non_empty_command_value(val: &Value) -> bool {
    match val {
        Value::String(s) => !s.trim().is_empty(),
        Value::Array(arr) => {
            !arr.is_empty()
                && arr.iter().all(Value::is_string)
                && arr
                    .iter()
                    .filter_map(Value::as_str)
                    .any(|s| !s.trim().is_empty())
        }
        _ => false,
    }
}

/// Returns `true` ONLY when an untracked Cursor Local ACP execute-like `session/request_permission`
/// payload carries at least one strict non-empty string or string-array command value across
/// `ACP_READ_ONLY_COMMAND_VALUE_KEYS` on `params_view`, `tc_val`, or any valid normalized
/// `rawInput` / `input` / `args` object, with zero malformed or empty-string containers and zero
/// invalid non-null command-value siblings across all scanned containers and keys.
fn cursor_permission_has_non_empty_command(params_view: &Value, tc_val: &Value) -> bool {
    let mut containers: Vec<Value> = vec![params_view.clone(), tc_val.clone()];
    for root in [params_view, tc_val] {
        for input_key in ["rawInput", "input", "args"] {
            let Some(val) = root.get(input_key) else {
                continue;
            };
            if val.is_null() {
                continue;
            }
            let (objs, had_err) = normalize_acp_raw_input_objects(Some(val));
            if had_err || objs.is_empty() || objs.iter().any(contains_whitespace_padded_key) {
                return false;
            }
            containers.extend(objs);
        }
    }
    let mut found_valid = false;
    for container in &containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = map.get(*key)
                && !val.is_null()
            {
                if !is_strict_non_empty_command_value(val) {
                    return false;
                }
                found_valid = true;
            }
        }
    }
    found_valid
}

fn is_terminal_or_invalid_cursor_tool_call_status(status: Option<&Value>) -> bool {
    match status {
        None | Some(Value::Null) => false,
        Some(Value::String(s)) => matches!(
            s.trim().to_ascii_lowercase().as_str(),
            "completed" | "succeeded" | "failed" | "error" | "cancelled"
        ),
        Some(_) => true,
    }
}

fn merge_json_values_into_array(existing: &Value, tracked: &Value) -> Value {
    let mut combined = Vec::new();
    match existing {
        Value::Array(arr) => combined.extend(arr.iter().cloned()),
        other => combined.push(other.clone()),
    }
    match tracked {
        Value::Array(arr) => combined.extend(arr.iter().cloned()),
        other => combined.push(other.clone()),
    }
    Value::Array(combined)
}

fn collect_exact_tool_call_ids(val: Option<&Value>, out: &mut Vec<String>) {
    match val {
        Some(Value::String(s)) => {
            if !s.trim().is_empty() && !out.iter().any(|existing| existing == s) {
                out.push(s.clone());
            }
        }
        Some(Value::Array(arr)) => {
            for item in arr {
                collect_exact_tool_call_ids(Some(item), out);
            }
        }
        _ => {}
    }
}

fn merge_tracked_into_cursor_classification_params(
    classification_params: &mut Value,
    tracked: &CursorTrackedToolCall,
) {
    match classification_params.get_mut("toolCall") {
        Some(Value::Object(tc_out)) => {
            if !tracked.kind.is_empty() {
                match tc_out.get("kind") {
                    None | Some(Value::Null) => {
                        tc_out.insert("kind".to_string(), Value::String(tracked.kind.clone()));
                    }
                    Some(Value::String(existing_kind)) => {
                        if existing_kind.trim().is_empty() {
                            tc_out.insert("kind".to_string(), Value::String(tracked.kind.clone()));
                        } else if !existing_kind.trim().eq_ignore_ascii_case(&tracked.kind) {
                            let merged = merge_json_values_into_array(
                                &Value::String(existing_kind.clone()),
                                &Value::String(tracked.kind.clone()),
                            );
                            tc_out.insert("kind".to_string(), merged);
                        }
                    }
                    Some(existing_non_string) => {
                        let merged = merge_json_values_into_array(
                            existing_non_string,
                            &Value::String(tracked.kind.clone()),
                        );
                        tc_out.insert("kind".to_string(), merged);
                    }
                }
            }
            if let Some(ref tracked_raw) = tracked.raw_input {
                match tc_out.get("rawInput") {
                    None | Some(Value::Null) => {
                        tc_out.insert("rawInput".to_string(), tracked_raw.clone());
                    }
                    Some(existing) if existing == tracked_raw => {}
                    Some(existing) => {
                        let merged = merge_json_values_into_array(existing, tracked_raw);
                        tc_out.insert("rawInput".to_string(), merged);
                    }
                }
            }
            if let Some(ref tracked_locs) = tracked.locations {
                match tc_out.get("locations") {
                    None | Some(Value::Null) => {
                        tc_out.insert("locations".to_string(), tracked_locs.clone());
                    }
                    Some(existing) if existing == tracked_locs => {}
                    Some(existing) => {
                        let merged = merge_json_values_into_array(existing, tracked_locs);
                        tc_out.insert("locations".to_string(), merged);
                    }
                }
            }
            if let Some(ref tracked_title) = tracked.title
                && !tracked_title.trim().is_empty()
            {
                match tc_out.get("title") {
                    None | Some(Value::Null) => {
                        tc_out.insert("title".to_string(), Value::String(tracked_title.clone()));
                    }
                    Some(Value::String(existing_title)) => {
                        if existing_title.trim().is_empty() {
                            tc_out
                                .insert("title".to_string(), Value::String(tracked_title.clone()));
                        } else if existing_title != tracked_title {
                            let keep_existing_for_mcp_placeholder =
                                is_cursor_generic_mcp_placeholder_title(tracked_title)
                                    && is_cursor_mcp_like_kind(&tracked.kind);
                            if !keep_existing_for_mcp_placeholder {
                                tc_out.insert(
                                    "title".to_string(),
                                    Value::String(format!("{existing_title} | {tracked_title}")),
                                );
                            }
                        }
                    }
                    Some(existing_non_string) => {
                        let merged = merge_json_values_into_array(
                            existing_non_string,
                            &Value::String(tracked_title.clone()),
                        );
                        tc_out.insert("title".to_string(), merged);
                    }
                }
            }
        }
        Some(Value::Array(arr)) => {
            let mut synthetic = serde_json::Map::new();
            if !tracked.kind.is_empty() {
                synthetic.insert("kind".to_string(), Value::String(tracked.kind.clone()));
            }
            if let Some(ref tracked_raw) = tracked.raw_input {
                synthetic.insert("rawInput".to_string(), tracked_raw.clone());
            }
            if let Some(ref tracked_locs) = tracked.locations {
                synthetic.insert("locations".to_string(), tracked_locs.clone());
            }
            if let Some(ref tracked_title) = tracked.title
                && !tracked_title.trim().is_empty()
            {
                synthetic.insert("title".to_string(), Value::String(tracked_title.clone()));
            }
            arr.push(Value::Object(synthetic));
        }
        _ => {}
    }
}

fn build_cursor_classification_params(params: &Value, tracked: &CursorTrackedToolCall) -> Value {
    let mut classification_params = params.clone();
    merge_tracked_into_cursor_classification_params(&mut classification_params, tracked);
    classification_params
}

fn collect_tracked_classification_params(
    params_view: &Value,
    tool_call_ids: &[String],
    consume: bool,
    tracked: &mut CursorTrackedToolCalls,
) -> Option<Value> {
    let mut merged: Option<Value> = None;
    for id in tool_call_ids {
        let entry = if consume {
            take_and_retire_cursor_tool_call(tracked, id.as_str())
        } else {
            tracked
                .entries
                .get(id.as_str())
                .and_then(Option::as_ref)
                .cloned()
        };
        if let Some(entry) = entry {
            let target = merged.get_or_insert_with(|| params_view.clone());
            merge_tracked_into_cursor_classification_params(target, &entry);
        }
    }
    merged
}

fn structured_input_map_matches_tracked(
    container: &serde_json::Map<String, Value>,
    tracked_raw_input: Option<&Value>,
) -> bool {
    match tracked_raw_input {
        Some(tracked_raw) => {
            let Some(tracked_raw_map) = tracked_raw.as_object() else {
                return false;
            };
            for container_key in ["rawInput", "input", "args"] {
                if let Some(val) = container.get(container_key)
                    && !val.is_null()
                    && val != tracked_raw
                {
                    return false;
                }
            }
            for cmd_key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
                if let Some(val) = container.get(*cmd_key)
                    && !val.is_null()
                    && tracked_raw_map.get(*cmd_key) != Some(val)
                {
                    return false;
                }
            }
            true
        }
        None => {
            for container_key in ["rawInput", "input", "args"] {
                if container.get(container_key).is_some_and(|v| !v.is_null()) {
                    return false;
                }
            }
            for cmd_key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
                if container.get(*cmd_key).is_some_and(|v| !v.is_null()) {
                    return false;
                }
            }
            true
        }
    }
}

fn inline_structured_input_matches_tracked(
    params_map: &serde_json::Map<String, Value>,
    tc_map: &serde_json::Map<String, Value>,
    tracked_raw_input: Option<&Value>,
) -> bool {
    structured_input_map_matches_tracked(params_map, tracked_raw_input)
        && structured_input_map_matches_tracked(tc_map, tracked_raw_input)
}

const ALLOWED_CURSOR_TOOL_CALL_UPDATE_PARAMS_KEYS: &[&str] = &["sessionId", "update", "_meta"];
const ALLOWED_CURSOR_TOOL_CALL_UPDATE_KEYS: &[&str] = &[
    "sessionUpdate",
    "toolCallId",
    "title",
    "kind",
    "status",
    "rawInput",
    "rawOutput",
    "locations",
    "content",
    "_meta",
];

enum CursorPermissionCorrelation {
    /// Request did not match Cursor execute-like correlation preconditions (e.g., non-Cursor
    /// runtime, valid non-execute-like kind whose `toolCallId` is untracked, `sessionId` matches,
    /// and cache is not overflowed, or standalone structured command/input request with valid
    /// shape, matching `sessionId`, no padded keys, no tracked `toolCallId`, and non-overflowed
    /// cache).
    NotApplicable,
    /// Request matched Cursor correlation guards (malformed/missing/array `toolCall`, missing or
    /// empty `kind`, whitespace-padded keys, tracked `toolCallId` cross-kind downgrade,
    /// overflowed per-turn cache, or bare/tracked execute correlation failure such as missing,
    /// poisoned/tombstoned, replayed, `sessionId` mismatch, or conflicting kind/structured input).
    /// When a tracked `tool_call` was available before rejection, `classification_params`
    /// preserves the merged tracked `rawInput`, `locations`, `title`, and `kind`.
    MissingOrRejected {
        classification_params: Option<Value>,
    },
    /// Request matched Cursor correlation preconditions and consumed a tracked `tool_call` entry.
    /// - `classification_params` always carries merged `tracked.raw_input`, `tracked.locations`,
    ///   `tracked.title`, and `tracked.kind` so action classification, MCP verification, and
    ///   escalated approval summaries inspect the real payload and metadata even for
    ///   mutating/privileged actions.
    /// - `read_only_params` is `Some(...)` ONLY for:
    ///   1. verified bare execute-like calls where all fail-closed cross-checks (kind,
    ///      title/command consistency, locations non-conflict, and validated `toolCall.content`
    ///      allowlist descriptor against verified read-only segments) pass; or
    ///   2. correlated non-execute `"read"` / `"search"` calls destined for the native
    ///      read/search verifier.
    Correlated {
        classification_params: Value,
        read_only_params: Option<Value>,
    },
}

/// Records or retires a per-turn Cursor Local ACP (`RuntimeKind::CursorCloud`) `session/update`
/// `tool_call` / `tool_call_update` entry uniformly across ALL tool kinds in a bounded active map
/// (`entries`, capped at `MAX_TRACKED_CURSOR_TOOL_CALLS`) paired with a bounded retired/evicted
/// ID set (`retired_ids`, capped at `MAX_RETIRED_CURSOR_TOOL_CALLS`).
///
/// Fail-closed invariants:
/// - Requires `params.sessionId == expected_session_id`.
/// - Preserves exact `toolCallId` strings (including embedded newlines).
/// - On `sessionUpdate == "tool_call"` (ALL kinds uniformly):
///   - If `toolCallId` is already in `retired_ids`, keeps it retired (no re-insertion).
///   - If `toolCallId` is already in `entries` (duplicate ID), immediately retires it into
///     `retired_ids` (freeing the active slot while ensuring correlation fails closed).
///   - Terminal (`"completed"`, `"succeeded"`, `"failed"`, `"error"`, `"cancelled"`) or non-string
///     non-null `status` values retire directly into `retired_ids` without consuming an active
///     `entries` slot.
///   - Refuses to insert new entries once `tracked.overflowed` or `MAX_TRACKED_CURSOR_TOOL_CALLS`
///     is reached and sets `tracked.overflowed = true`.
///   - Poisons the active slot to `None` on whitespace-padded keys, any unexpected non-null keys
///     on `params` (`"sessionId"`, `"update"`, `"_meta"`) or `update` (`"sessionUpdate"`,
///     `"toolCallId"`, `"title"`, `"kind"`, `"status"`, `"rawInput"`, `"rawOutput"`, `"locations"`,
///     `"content"`, `"_meta"`), malformed/missing/empty `kind`, non-string `title`,
///     malformed/padded `locations`, or invalid `rawInput` (execute-like kinds require a JSON
///     object; non-execute kinds permit omitted/`null` or a JSON object).
/// - On `sessionUpdate == "tool_call_update"`:
///   - Terminal/invalid `status` evicts the ID from `entries` and retires it into `retired_ids`
///     so sequential completed calls keep active `entries` bounded while blocking replay.
///   - Already-retired IDs remain retired.
///   - Already-tracked entries poison to `None` on whitespace-padded keys, any unexpected non-null
///     keys on `params` or `update`, or conflicting non-null `rawInput`, `kind`, `title` (including
///     non-string `title` when initial `title` was omitted), or `locations`.
///   - Untracked non-terminal updates retire the ID directly into `retired_ids`.
fn record_cursor_acp_tool_call_update(
    params: &Value,
    expected_session_id: &str,
    tracked: &mut CursorTrackedToolCalls,
) {
    let Some(params_map) = params.as_object() else {
        return;
    };
    if params_map.get("sessionId").and_then(Value::as_str) != Some(expected_session_id) {
        return;
    }
    let Some(update) = params_map.get("update").and_then(Value::as_object) else {
        return;
    };
    let Some(session_update) = update.get("sessionUpdate").and_then(Value::as_str) else {
        return;
    };
    let Some(tool_call_id) = update
        .get("toolCallId")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())
    else {
        return;
    };
    let has_unexpected_keys =
        !object_non_null_keys_allowed(params_map, ALLOWED_CURSOR_TOOL_CALL_UPDATE_PARAMS_KEYS, &[])
            || !object_non_null_keys_allowed(update, ALLOWED_CURSOR_TOOL_CALL_UPDATE_KEYS, &[]);

    match session_update {
        "tool_call" => {
            if tracked.retired_ids.contains(tool_call_id) {
                return;
            }
            if tracked.entries.contains_key(tool_call_id) {
                retire_cursor_tool_call_id(tracked, tool_call_id);
                return;
            }
            if is_terminal_or_invalid_cursor_tool_call_status(update.get("status")) {
                retire_cursor_tool_call_id(tracked, tool_call_id);
                return;
            }
            if tracked.overflowed || tracked.entries.len() >= MAX_TRACKED_CURSOR_TOOL_CALLS {
                tracked.overflowed = true;
                return;
            }

            let has_padded_keys = contains_whitespace_padded_key(params);
            if has_padded_keys || has_unexpected_keys {
                tracked.entries.insert(tool_call_id.to_string(), None);
                return;
            }
            let Some(kind) = update
                .get("kind")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
            else {
                tracked.entries.insert(tool_call_id.to_string(), None);
                return;
            };
            let title = match update.get("title") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.clone()),
                Some(_) => {
                    tracked.entries.insert(tool_call_id.to_string(), None);
                    return;
                }
            };
            let raw_input = match update.get("rawInput") {
                None | Some(Value::Null) => {
                    if is_cursor_execute_like_kind(&kind) {
                        tracked.entries.insert(tool_call_id.to_string(), None);
                        return;
                    }
                    None
                }
                Some(v) if v.is_object() => Some(v.clone()),
                Some(_) => {
                    tracked.entries.insert(tool_call_id.to_string(), None);
                    return;
                }
            };
            let locations = match update.get("locations") {
                None | Some(Value::Null) => None,
                Some(locs) => {
                    let include_move = matches!(kind.as_str(), "move" | "rename");
                    if contains_whitespace_padded_key(locs)
                        || collect_target_paths_from_changes(
                            locs,
                            &mut Vec::new(),
                            &mut Vec::new(),
                            false,
                            include_move,
                        )
                        .is_err()
                    {
                        tracked.entries.insert(tool_call_id.to_string(), None);
                        return;
                    }
                    Some(locs.clone())
                }
            };
            tracked.entries.insert(
                tool_call_id.to_string(),
                Some(CursorTrackedToolCall {
                    kind,
                    title,
                    raw_input,
                    locations,
                }),
            );
        }
        "tool_call_update" => {
            let has_padded_keys = contains_whitespace_padded_key(params);
            let terminal_or_invalid_status =
                is_terminal_or_invalid_cursor_tool_call_status(update.get("status"));
            if terminal_or_invalid_status {
                retire_cursor_tool_call_id(tracked, tool_call_id);
                return;
            }
            if tracked.retired_ids.contains(tool_call_id) {
                return;
            }
            if let Some(slot) = tracked.entries.get_mut(tool_call_id) {
                if let Some(existing) = slot.as_ref() {
                    let structured_input_conflict =
                        !structured_input_map_matches_tracked(update, existing.raw_input.as_ref());
                    let kind_conflict =
                        update
                            .get("kind")
                            .filter(|v| !v.is_null())
                            .is_some_and(|v| {
                                v.as_str().map(|s| s.trim().to_ascii_lowercase()).as_deref()
                                    != Some(existing.kind.as_str())
                            });
                    let title_conflict = update
                        .get("title")
                        .filter(|v| !v.is_null())
                        .is_some_and(|v| !v.is_string() || v.as_str() != existing.title.as_deref());
                    let locations_conflict = update
                        .get("locations")
                        .filter(|v| !v.is_null())
                        .is_some_and(|v| existing.locations.as_ref() != Some(v));
                    if has_padded_keys
                        || has_unexpected_keys
                        || structured_input_conflict
                        || kind_conflict
                        || title_conflict
                        || locations_conflict
                    {
                        *slot = None;
                    }
                }
            } else {
                retire_cursor_tool_call_id(tracked, tool_call_id);
            }
        }
        _ => {}
    }
}

/// Parses `toolCall.content` for Cursor Local ACP execute permission requests.
///
/// Permits:
/// - absent, `null`, or `[]` -> `Ok(None)`
/// - exact 1-element allowlist descriptor
///   `[{ "type": "content", "content": { "type": "text", "text": "Not in allowlist: <names>" } }]`
///   with zero extra keys on the outer or inner objects and a non-empty comma-separated list of
///   bare command names -> `Ok(Some(names))`
///
/// Rejects all other shapes with `Err(())`.
fn parse_cursor_allowlist_descriptor_content(
    content: Option<&Value>,
) -> Result<Option<Vec<String>>, ()> {
    let Some(content_val) = content else {
        return Ok(None);
    };
    if content_val.is_null() {
        return Ok(None);
    }
    let arr = content_val.as_array().ok_or(())?;
    if arr.is_empty() {
        return Ok(None);
    }
    if arr.len() != 1 {
        return Err(());
    }
    let outer = arr[0].as_object().ok_or(())?;
    if outer.len() != 2 {
        return Err(());
    }
    if outer.get("type").and_then(Value::as_str) != Some("content") {
        return Err(());
    }
    let inner = outer.get("content").and_then(Value::as_object).ok_or(())?;
    if inner.len() != 2 {
        return Err(());
    }
    if inner.get("type").and_then(Value::as_str) != Some("text") {
        return Err(());
    }
    let text = inner.get("text").and_then(Value::as_str).ok_or(())?;
    let rest = text.strip_prefix("Not in allowlist: ").ok_or(())?;
    if rest.is_empty() || rest != rest.trim() || rest.bytes().any(|b| b.is_ascii_control()) {
        return Err(());
    }
    let mut names = Vec::new();
    for (idx, raw_part) in rest.split(',').enumerate() {
        let name = if idx == 0 {
            raw_part
        } else {
            raw_part.strip_prefix(' ').unwrap_or(raw_part)
        };
        if name.is_empty()
            || name != name.trim()
            || name.starts_with('-')
            || name.starts_with('.')
            || name.contains('/')
            || name.contains('\\')
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'+'))
        {
            return Err(());
        }
        names.push(name.to_string());
    }
    if names.is_empty() {
        return Err(());
    }
    Ok(Some(names))
}

fn build_verified_cursor_read_only_params(
    params: &Value,
    tc_val: &Value,
    tc_map: &serde_json::Map<String, Value>,
    req_kind_lower: &str,
    tracked: &CursorTrackedToolCall,
    workspace_root: Option<&str>,
    allow_git_read_only: bool,
) -> Option<Value> {
    if !is_cursor_execute_like_kind(&tracked.kind) || tracked.kind != req_kind_lower {
        return None;
    }
    let raw_input = tracked.raw_input.as_ref()?;
    let raw_map = raw_input.as_object()?;
    if contains_whitespace_padded_key(raw_input) {
        return None;
    }

    let req_title = match tc_map.get("title") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.as_str()),
        Some(_) => return None,
    };
    if let Some(ref tracked_title) = tracked.title
        && req_title != Some(tracked_title.as_str())
    {
        return None;
    }
    if let Some(title) = req_title
        && let Some(unwrapped) = title.strip_prefix('`').and_then(|s| s.strip_suffix('`'))
    {
        let mut matched_any_command_key = false;
        for key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = raw_map.get(*key)
                && !val.is_null()
            {
                let cmd_str = val.as_str()?;
                if unwrapped != cmd_str {
                    return None;
                }
                matched_any_command_key = true;
            }
        }
        if !matched_any_command_key {
            return None;
        }
    }

    let tc_locations = tc_map.get("locations").filter(|v| !v.is_null());
    if let Some(ref tracked_locs) = tracked.locations {
        if contains_whitespace_padded_key(tracked_locs) {
            return None;
        }
        if let Some(req_locs) = tc_locations
            && req_locs != tracked_locs
        {
            return None;
        }
    }

    let allowlist_names = parse_cursor_allowlist_descriptor_content(tc_map.get("content")).ok()?;
    if let Some(ref names) = allowlist_names {
        let ws_str = workspace_root?;
        canonical_existing_workspace_root(Some(ws_str))?;
        let ws_path = Path::new(ws_str.trim());
        let effective_cwd = resolve_declared_payload_cwd(
            &[params, tc_val, raw_input],
            ws_path,
            ACP_READ_ONLY_CWD_KEYS,
        )?;
        let mut verified_programs_intersection: Option<Vec<String>> = None;
        for key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = raw_map.get(*key)
                && !val.is_null()
            {
                let segments = verify_and_extract_read_only_command_segments_in_cwd(
                    val,
                    ws_path,
                    &effective_cwd,
                    false,
                    allow_git_read_only,
                )?;
                let mut seg_programs: Vec<String> = Vec::with_capacity(segments.len());
                for (argv, _) in segments {
                    if let Some(prog) = argv.first() {
                        seg_programs.push(prog.clone());
                    }
                }
                verified_programs_intersection = match verified_programs_intersection {
                    None => Some(seg_programs),
                    Some(prev) => Some(
                        prev.into_iter()
                            .filter(|p| seg_programs.contains(p))
                            .collect(),
                    ),
                };
            }
        }
        let verified_programs = verified_programs_intersection?;
        if !names.iter().all(|name| verified_programs.contains(name)) {
            return None;
        }
    }

    let mut effective_params = params.clone();
    let tc_out = effective_params
        .get_mut("toolCall")
        .and_then(Value::as_object_mut)?;
    tc_out.insert("rawInput".to_string(), raw_input.clone());
    if let Some(ref tracked_locs) = tracked.locations
        && tc_out.get("locations").is_none_or(Value::is_null)
    {
        tc_out.insert("locations".to_string(), tracked_locs.clone());
    }
    if allowlist_names.is_some() {
        tc_out.remove("content");
    }
    Some(effective_params)
}

fn cursor_execute_metadata_consistent(
    params_map: &serde_json::Map<String, Value>,
    tc_map: &serde_json::Map<String, Value>,
    tracked: &CursorTrackedToolCall,
) -> bool {
    let req_tc_title = match tc_map.get("title") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.as_str()),
        Some(_) => return false,
    };
    let req_params_title = match params_map.get("title") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.as_str()),
        Some(_) => return false,
    };
    if req_tc_title
        .zip(req_params_title)
        .is_some_and(|(a, b)| !a.trim().is_empty() && !b.trim().is_empty() && a != b)
    {
        return false;
    }
    if let Some(ref tracked_title) = tracked.title {
        if req_tc_title != Some(tracked_title.as_str()) {
            return false;
        }
        if let Some(pt) = req_params_title
            && !pt.trim().is_empty()
            && pt != tracked_title.as_str()
        {
            return false;
        }
    }
    for title in [req_tc_title, req_params_title].into_iter().flatten() {
        if let Some(unwrapped) = title.strip_prefix('`').and_then(|s| s.strip_suffix('`')) {
            let Some(raw_map) = tracked.raw_input.as_ref().and_then(Value::as_object) else {
                return false;
            };
            let mut matched_any = false;
            for key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
                if let Some(val) = raw_map.get(*key)
                    && !val.is_null()
                {
                    if val.as_str() != Some(unwrapped) {
                        return false;
                    }
                    matched_any = true;
                }
            }
            if !matched_any {
                return false;
            }
        }
    }
    if tracked
        .locations
        .as_ref()
        .is_some_and(contains_whitespace_padded_key)
    {
        return false;
    }
    let req_tc_locations = tc_map.get("locations").filter(|v| !v.is_null());
    let req_params_locations = params_map.get("locations").filter(|v| !v.is_null());
    if let Some(ref tracked_locs) = tracked.locations
        && ((req_tc_locations.is_some() && req_tc_locations != Some(tracked_locs))
            || (req_params_locations.is_some() && req_params_locations != Some(tracked_locs)))
    {
        return false;
    }
    true
}

/// Fail-closed correlation of a Cursor Local ACP (`RuntimeKind::CursorCloud`)
/// `session/request_permission` payload against its per-turn `session/update` (`tool_call`)
/// cache entry. Evicts and retires the matching cache entry on first permission request to
/// prevent replay while freeing active capacity.
fn correlate_cursor_acp_permission_request(
    params: &Value,
    expected_session_id: &str,
    tracked: &mut CursorTrackedToolCalls,
    workspace_root: Option<&str>,
    allow_git_read_only: bool,
) -> CursorPermissionCorrelation {
    let has_padded_keys = contains_whitespace_padded_key(params);
    let trimmed_owned = has_padded_keys.then(|| trim_json_keys_merging_collisions(params));
    let params_view = trimmed_owned.as_ref().unwrap_or(params);

    let Some(params_map) = params_view.as_object() else {
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params: None,
        };
    };

    let session_matches =
        params_map.get("sessionId").and_then(Value::as_str) == Some(expected_session_id);

    let Some(tc_val) = params_map.get("toolCall") else {
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params: None,
        };
    };

    let Some(tc_map) = tc_val.as_object() else {
        let mut tc_objs = Vec::new();
        collect_object_values(Some(tc_val), &mut tc_objs);
        let mut ids = Vec::new();
        for obj in tc_objs {
            collect_exact_tool_call_ids(obj.get("toolCallId"), &mut ids);
        }
        let classification_params =
            collect_tracked_classification_params(params_view, &ids, session_matches, tracked);
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params,
        };
    };

    let mut tc_ids = Vec::new();
    collect_exact_tool_call_ids(tc_map.get("toolCallId"), &mut tc_ids);
    let malformed_tool_call_id = tc_map
        .get("toolCallId")
        .is_some_and(|v| !v.is_null() && !v.is_string());

    let Some(req_kind_lower) = tc_map
        .get("kind")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
    else {
        let classification_params =
            collect_tracked_classification_params(params_view, &tc_ids, session_matches, tracked);
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params,
        };
    };

    let any_tracked = tc_ids
        .iter()
        .any(|id| tracked.entries.contains_key(id.as_str()));
    let any_retired = tc_ids
        .iter()
        .any(|id| tracked.retired_ids.contains(id.as_str()));
    let single_tool_call_id = tc_map
        .get("toolCallId")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty());

    if !is_cursor_execute_like_kind(&req_kind_lower) {
        if any_tracked {
            if !session_matches {
                let classification_params =
                    collect_tracked_classification_params(params_view, &tc_ids, false, tracked);
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params,
                };
            }
            if has_padded_keys
                || malformed_tool_call_id
                || single_tool_call_id.is_none()
                || any_retired
                || tracked.retired_overflowed
            {
                let classification_params =
                    collect_tracked_classification_params(params_view, &tc_ids, true, tracked);
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params,
                };
            }
            let tool_call_id = single_tool_call_id.unwrap();
            let Some(tracked_entry) = take_and_retire_cursor_tool_call(tracked, tool_call_id)
            else {
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params: None,
                };
            };
            let classification_params =
                build_cursor_classification_params(params_view, &tracked_entry);
            let tracked_has_command_key = tracked_entry.raw_input.as_ref().is_some_and(|raw| {
                raw.as_object().is_none_or(|map| {
                    ACP_READ_ONLY_COMMAND_VALUE_KEYS
                        .iter()
                        .any(|key| map.get(*key).is_some_and(|v| !v.is_null()))
                        || map.iter().any(|(k, v)| {
                            !v.is_null()
                                && matches!(
                                    k.to_ascii_lowercase().as_str(),
                                    "command"
                                        | "cmd"
                                        | "commandline"
                                        | "command_line"
                                        | "parsedcmd"
                                        | "parsed_cmd"
                                        | "shell"
                                        | "script"
                                        | "argv"
                                )
                        })
                })
            });
            if is_cursor_execute_like_kind(&tracked_entry.kind)
                || tracked_entry.kind.is_empty()
                || tracked_entry.kind != req_kind_lower
                || tracked_entry
                    .raw_input
                    .as_ref()
                    .is_some_and(contains_whitespace_padded_key)
                || tracked_has_command_key
                || !inline_structured_input_matches_tracked(
                    params_map,
                    tc_map,
                    tracked_entry.raw_input.as_ref(),
                )
            {
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params: Some(classification_params),
                };
            }
            let req_tc_title = match tc_map.get("title") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.as_str()),
                Some(_) => {
                    return CursorPermissionCorrelation::MissingOrRejected {
                        classification_params: Some(classification_params),
                    };
                }
            };
            let req_params_title = match params_map.get("title") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.as_str()),
                Some(_) => {
                    return CursorPermissionCorrelation::MissingOrRejected {
                        classification_params: Some(classification_params),
                    };
                }
            };
            let title_matches_tracked = |req_t: &str| -> bool {
                if req_t.trim().is_empty() {
                    return true;
                }
                let Some(ref tt) = tracked_entry.title else {
                    return true;
                };
                if tt.trim().is_empty() || tt == req_t {
                    return true;
                }
                is_cursor_generic_mcp_placeholder_title(tt)
                    && is_cursor_mcp_like_kind(&req_kind_lower)
            };
            if req_tc_title.is_some_and(|rt| !title_matches_tracked(rt))
                || req_params_title.is_some_and(|rt| !title_matches_tracked(rt))
                || req_tc_title
                    .zip(req_params_title)
                    .is_some_and(|(a, b)| !a.trim().is_empty() && !b.trim().is_empty() && a != b)
            {
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params: Some(classification_params),
                };
            }
            let req_tc_locations = tc_map.get("locations").filter(|v| !v.is_null());
            let req_params_locations = params_map.get("locations").filter(|v| !v.is_null());
            if tracked_entry
                .locations
                .as_ref()
                .is_some_and(contains_whitespace_padded_key)
                || (req_tc_locations.is_some()
                    && req_tc_locations != tracked_entry.locations.as_ref())
                || (req_params_locations.is_some()
                    && req_params_locations != tracked_entry.locations.as_ref())
            {
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params: Some(classification_params),
                };
            }
            let read_only_params = matches!(req_kind_lower.as_str(), "read" | "search")
                .then(|| classification_params.clone());
            return CursorPermissionCorrelation::Correlated {
                classification_params,
                read_only_params,
            };
        }
        if tracked.overflowed
            || tracked.retired_overflowed
            || any_retired
            || has_padded_keys
            || malformed_tool_call_id
            || !session_matches
        {
            return CursorPermissionCorrelation::MissingOrRejected {
                classification_params: None,
            };
        }
        return CursorPermissionCorrelation::NotApplicable;
    }

    let has_structured_input = CURSOR_STRUCTURED_COMMAND_OR_INPUT_KEYS.iter().any(|k| {
        params_map.get(*k).is_some_and(|v| !v.is_null())
            || tc_map.get(*k).is_some_and(|v| !v.is_null())
    });

    if has_structured_input {
        if !any_tracked {
            if tracked.overflowed
                || tracked.retired_overflowed
                || any_retired
                || has_padded_keys
                || malformed_tool_call_id
                || !session_matches
                || !cursor_permission_has_non_empty_command(params_view, tc_val)
            {
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params: None,
                };
            }
            return CursorPermissionCorrelation::NotApplicable;
        }
        if !session_matches {
            let classification_params =
                collect_tracked_classification_params(params_view, &tc_ids, false, tracked);
            return CursorPermissionCorrelation::MissingOrRejected {
                classification_params,
            };
        }
        if has_padded_keys
            || malformed_tool_call_id
            || single_tool_call_id.is_none()
            || any_retired
            || tracked.retired_overflowed
        {
            let classification_params =
                collect_tracked_classification_params(params_view, &tc_ids, true, tracked);
            return CursorPermissionCorrelation::MissingOrRejected {
                classification_params,
            };
        }
        let tool_call_id = single_tool_call_id.unwrap();
        let Some(tracked_entry) = take_and_retire_cursor_tool_call(tracked, tool_call_id) else {
            return CursorPermissionCorrelation::MissingOrRejected {
                classification_params: None,
            };
        };
        let metadata_consistent =
            cursor_execute_metadata_consistent(params_map, tc_map, &tracked_entry);
        let classification_params = build_cursor_classification_params(params_view, &tracked_entry);
        if (!tracked_entry.kind.is_empty() && tracked_entry.kind != req_kind_lower)
            || !metadata_consistent
            || !inline_structured_input_matches_tracked(
                params_map,
                tc_map,
                tracked_entry.raw_input.as_ref(),
            )
        {
            return CursorPermissionCorrelation::MissingOrRejected {
                classification_params: Some(classification_params),
            };
        }
        let read_only_params = build_verified_cursor_read_only_params(
            params,
            tc_val,
            tc_map,
            &req_kind_lower,
            &tracked_entry,
            workspace_root,
            allow_git_read_only,
        );
        return CursorPermissionCorrelation::Correlated {
            classification_params,
            read_only_params,
        };
    }

    if !session_matches {
        let classification_params =
            collect_tracked_classification_params(params_view, &tc_ids, false, tracked);
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params,
        };
    }
    if has_padded_keys
        || malformed_tool_call_id
        || single_tool_call_id.is_none()
        || any_retired
        || tracked.retired_overflowed
    {
        let classification_params =
            collect_tracked_classification_params(params_view, &tc_ids, true, tracked);
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params,
        };
    }
    let tool_call_id = single_tool_call_id.unwrap();

    let Some(tracked_entry) = take_and_retire_cursor_tool_call(tracked, tool_call_id) else {
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params: None,
        };
    };

    let metadata_consistent =
        cursor_execute_metadata_consistent(params_map, tc_map, &tracked_entry);
    let classification_params = build_cursor_classification_params(params_view, &tracked_entry);
    if (!tracked_entry.kind.is_empty() && tracked_entry.kind != req_kind_lower)
        || !metadata_consistent
    {
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params: Some(classification_params),
        };
    }

    let read_only_params = build_verified_cursor_read_only_params(
        params,
        tc_val,
        tc_map,
        &req_kind_lower,
        &tracked_entry,
        workspace_root,
        allow_git_read_only,
    );

    CursorPermissionCorrelation::Correlated {
        classification_params,
        read_only_params,
    }
}

/// Fail-closed verifier for Codex `item/commandExecution/requestApproval` payloads permitting ONLY
/// curated read-only inspection commands strictly confined within an existing `workspace_root`
/// directory (always returns `false` when `workspace_root` is `None`), enforcing a strict
/// positive payload key allowlist, active thread/turn/environment binding, and declared-`cwd`
/// path resolution.
fn is_safe_read_only_codex_command_approval_for_turn(
    params: &Value,
    workspace_root: Option<&str>,
    expected_thread_id: Option<&str>,
    expected_turn_id: Option<&str>,
    allow_login_shell_wrapper: bool,
    allow_git_read_only: bool,
) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    if canonical_existing_workspace_root(Some(ws_str)).is_none() {
        return false;
    }
    let ws_path = Path::new(ws_str.trim());

    if contains_whitespace_padded_key(params) {
        return false;
    }
    let Some(map) = params.as_object() else {
        return false;
    };
    if !object_non_null_keys_allowed(
        map,
        ALLOWED_CODEX_READ_ONLY_COMMAND_KEYS,
        &[
            "threadId",
            "turnId",
            "itemId",
            "rawInput",
            "input",
            "startedAtMs",
            "environmentId",
            "commandActions",
            "proposedExecpolicyAmendment",
            "availableDecisions",
        ],
    ) {
        return false;
    }

    let mut nested_inputs: Vec<Value> = Vec::new();
    for input_key in ["rawInput", "input"] {
        let Some(raw_val) = map.get(input_key) else {
            continue;
        };
        if raw_val.is_null() {
            continue;
        }
        let Some(obj) = raw_val.as_object() else {
            return false;
        };
        if contains_whitespace_padded_key(raw_val)
            || !object_non_null_keys_allowed(obj, ALLOWED_CODEX_READ_ONLY_COMMAND_KEYS, &[])
        {
            return false;
        }
        nested_inputs.push(raw_val.clone());
    }

    let mut containers: Vec<&Value> = Vec::with_capacity(1 + nested_inputs.len());
    containers.push(params);
    containers.extend(nested_inputs.iter());

    let Some(effective_cwd) =
        resolve_declared_payload_cwd(&containers, ws_path, CODEX_READ_ONLY_CWD_KEYS)
    else {
        return false;
    };

    let mut found_command = false;
    let mut verified_piped_segment_argvs: Option<Vec<Vec<String>>> = None;
    for container in &containers {
        let Some(c_map) = container.as_object() else {
            continue;
        };
        for key in CODEX_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = c_map.get(*key)
                && !val.is_null()
            {
                let Some(segments) = verify_and_extract_read_only_command_segments_in_cwd(
                    val,
                    ws_path,
                    &effective_cwd,
                    allow_login_shell_wrapper,
                    allow_git_read_only,
                ) else {
                    return false;
                };
                let current_piped: Vec<Vec<String>> = segments
                    .into_iter()
                    .filter_map(|(seg_argv, receives_stdin_pipe)| {
                        receives_stdin_pipe.then_some(seg_argv)
                    })
                    .collect();
                match &mut verified_piped_segment_argvs {
                    None => verified_piped_segment_argvs = Some(current_piped),
                    Some(existing) => {
                        existing.retain(|seg| current_piped.contains(seg));
                    }
                }
                found_command = true;
            }
        }
    }
    if !found_command {
        return false;
    }
    let verified_piped_segment_argvs = verified_piped_segment_argvs.unwrap_or_default();

    if !validate_codex_top_level_metadata(
        map,
        ws_path,
        &effective_cwd,
        expected_thread_id,
        expected_turn_id,
        allow_login_shell_wrapper,
        allow_git_read_only,
        &verified_piped_segment_argvs,
    ) {
        return false;
    }

    // Uniformly verify any declared locations/paths across all containers remain strictly confined.
    let Some(extracted_paths) =
        extract_read_only_container_paths(&containers, ws_path, &effective_cwd)
    else {
        return false;
    };
    for (p, p_cwd) in &extracted_paths {
        if !is_confined_read_only_path_in_cwd(p, ws_path, p_cwd) {
            return false;
        }
    }
    true
}

#[cfg(test)]
fn is_safe_read_only_codex_command_approval(params: &Value, workspace_root: Option<&str>) -> bool {
    is_safe_read_only_codex_command_approval_for_turn(
        params,
        workspace_root,
        None,
        None,
        true,
        true,
    )
}

// ---------------------------------------------------------------------------
// Workspace-confined shell command verification for bound-workspace `AutoEdit`
// ---------------------------------------------------------------------------

const MAX_WORKSPACE_COMMAND_BYTES: usize = 16 * 1024;
const MAX_WORKSPACE_COMMAND_SEGMENTS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkspaceSegmentSeparator {
    And,
    Or,
    Semi,
    Pipe,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum WorkspaceRedirection {
    FdDup,
    File(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WorkspaceShellSegment {
    tokens: Vec<String>,
    redirections: Vec<WorkspaceRedirection>,
    next_sep: Option<WorkspaceSegmentSeparator>,
}

const WORKSPACE_SAFE_FILE_COMMANDS: &[&str] = &[
    "ls", "pwd", "cat", "head", "tail", "rg", "grep", "find", "wc", "sort", "uniq", "cut", "tr",
    "diff", "stat", "file", "tree", "echo", "printf", "date", "uname", "whoami", "mkdir", "touch",
    "cp", "mv", "rm", "rmdir", "true", "false",
];

const WORKSPACE_FORBIDDEN_NODE_SCRIPTS: &[&str] = &[
    "publish",
    "login",
    "logout",
    "unpublish",
    "deploy",
    "token",
    "owner",
    "access",
    "deprecate",
    "config",
    "set",
];

const WORKSPACE_FORBIDDEN_NODE_SCRIPT_SUBSTRINGS: &[&str] = &[
    "publish",
    "unpublish",
    "deploy",
    "release",
    "login",
    "logout",
    "token",
    "push",
];

const WORKSPACE_PATH_FLAGS: &[&str] = &[
    "-C",
    "--cwd",
    "--chdir",
    "--prefix",
    "--manifest-path",
    "--target-dir",
    "--out-dir",
    "--outDir",
    "--outFile",
    "--rootDir",
    "--tsBuildInfoFile",
    "--git-dir",
    "--work-tree",
    "-t",
    "-T",
    "--target-directory",
    "-d",
    "-f",
    "--file",
    "-o",
    "--output",
    "--output-file",
    "-i",
    "--input",
    "--dir",
    "--directory",
    "--path",
    "--root",
    "--rootdir",
    "--basetemp",
    "--confcutdir",
    "--config",
    "--project",
    "--files-from",
    "--exclude-from",
];

fn is_workspace_shell_wrapper_binary(program: &str) -> bool {
    is_shell_wrapper_binary(program)
        || matches!(
            program,
            "zsh" | "/bin/zsh" | "/usr/bin/zsh" | "/usr/local/bin/zsh"
        )
}

fn is_workspace_single_level_shell_wrapper(argv: &[String]) -> bool {
    argv.len() == 3
        && is_workspace_shell_wrapper_binary(argv[0].as_str())
        && matches!(argv[1].as_str(), "-c" | "-lc")
}

/// Fail-closed quote-aware parser for workspace-confined shell commands under `AutoEdit`.
///
/// Supports `&&`, `||`, `;`, `|` chains/pipelines and safe redirections (`2>&1`, `1>&2`, `>`,
/// `>>`, `<`, `1>`, `1>>`, `2>`, `2>>`). Rejects control chars/newlines, unclosed quotes,
/// variable/command substitution (`$`, `` ` `` outside single quotes), subshells `(`, `)`,
/// process substitution `<(`, `>(`, heredocs `<<`, brace expansion `{`, `}`, unquoted `\`, `!`,
/// `#`, standalone `&`, `|&`, and malformed/empty segments.
fn parse_workspace_confined_shell_segments(command: &str) -> Option<Vec<WorkspaceShellSegment>> {
    if command.is_empty()
        || command.len() > MAX_WORKSPACE_COMMAND_BYTES
        || command.trim().is_empty()
        || command
            .bytes()
            .any(|b| b == 0 || b == b'\n' || b == b'\r' || (b < 0x20 && b != b'\t') || b == 0x7f)
    {
        return None;
    }

    let mut segments: Vec<WorkspaceShellSegment> = Vec::new();
    let mut tokens: Vec<String> = Vec::new();
    let mut redirections: Vec<WorkspaceRedirection> = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut token_had_quote = false;
    let mut pending_redir_file = false;
    let mut quote: Option<char> = None;

    let bytes = command.as_bytes();
    let len = bytes.len();
    let mut idx = 0usize;

    let finish_token = |tokens: &mut Vec<String>,
                        redirections: &mut Vec<WorkspaceRedirection>,
                        current: &mut String,
                        in_token: &mut bool,
                        token_had_quote: &mut bool,
                        pending_redir_file: &mut bool|
     -> bool {
        if !*in_token {
            return true;
        }
        let tok = std::mem::take(current);
        *in_token = false;
        *token_had_quote = false;
        if *pending_redir_file {
            if tok.is_empty() {
                return false;
            }
            redirections.push(WorkspaceRedirection::File(tok));
            *pending_redir_file = false;
        } else {
            tokens.push(tok);
        }
        true
    };

    while idx < len {
        let ch = command[idx..].chars().next()?;
        match quote {
            Some('\'') => {
                if ch == '\'' {
                    quote = None;
                } else {
                    current.push(ch);
                }
                idx += ch.len_utf8();
            }
            Some('"') => {
                if ch == '"' {
                    quote = None;
                    idx += 1;
                } else if ch == '$' || ch == '`' {
                    return None;
                } else if ch == '\\' {
                    if bytes.get(idx + 1) == Some(&b'"') {
                        current.push('"');
                        idx += 2;
                    } else {
                        return None;
                    }
                } else {
                    current.push(ch);
                    idx += ch.len_utf8();
                }
            }
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    in_token = true;
                    token_had_quote = true;
                    idx += 1;
                }
                c if c.is_ascii_whitespace() => {
                    if !finish_token(
                        &mut tokens,
                        &mut redirections,
                        &mut current,
                        &mut in_token,
                        &mut token_had_quote,
                        &mut pending_redir_file,
                    ) {
                        return None;
                    }
                    idx += 1;
                }
                '$' | '`' | '(' | ')' | '{' | '}' | '\\' | '!' | '#' | '*' | '?' | '[' | ']' => {
                    return None;
                }
                '|' | '&' | ';' => {
                    if !finish_token(
                        &mut tokens,
                        &mut redirections,
                        &mut current,
                        &mut in_token,
                        &mut token_had_quote,
                        &mut pending_redir_file,
                    ) || pending_redir_file
                        || tokens.is_empty()
                    {
                        return None;
                    }
                    let rest = &command[idx..];
                    let (op_len, sep) = if rest.starts_with("&&") {
                        (2usize, WorkspaceSegmentSeparator::And)
                    } else if rest.starts_with("||") {
                        (2usize, WorkspaceSegmentSeparator::Or)
                    } else if rest.starts_with("|&") {
                        return None;
                    } else if ch == '|' {
                        (1usize, WorkspaceSegmentSeparator::Pipe)
                    } else if ch == ';' {
                        (1usize, WorkspaceSegmentSeparator::Semi)
                    } else {
                        // Reject standalone `&` (backgrounding / `&>`).
                        return None;
                    };
                    let after_op = idx + op_len;
                    if bytes
                        .get(after_op)
                        .is_some_and(|b| matches!(b, b'|' | b'&' | b';'))
                    {
                        return None;
                    }
                    segments.push(WorkspaceShellSegment {
                        tokens: std::mem::take(&mut tokens),
                        redirections: std::mem::take(&mut redirections),
                        next_sep: Some(sep),
                    });
                    if segments.len() >= MAX_WORKSPACE_COMMAND_SEGMENTS {
                        return None;
                    }
                    idx = after_op;
                }
                '>' | '<' => {
                    if pending_redir_file {
                        return None;
                    }
                    // Handle optional explicit fd prefix (`1>`/`2>`/`0<`, plus `2>&1`/`1>&2`).
                    let mut fd_prefix: Option<u8> = None;
                    if in_token
                        && !token_had_quote
                        && !current.is_empty()
                        && current.bytes().all(|b| b.is_ascii_digit())
                    {
                        if ch == '>' && (current == "1" || current == "2") {
                            fd_prefix = Some(current.as_bytes()[0]);
                            current.clear();
                            in_token = false;
                        } else if ch == '<' && current == "0" {
                            fd_prefix = Some(b'0');
                            current.clear();
                            in_token = false;
                        } else {
                            return None;
                        }
                    } else if !finish_token(
                        &mut tokens,
                        &mut redirections,
                        &mut current,
                        &mut in_token,
                        &mut token_had_quote,
                        &mut pending_redir_file,
                    ) {
                        return None;
                    }

                    let rest = &command[idx..];
                    if ch == '>' {
                        if let Some(fd) = fd_prefix
                            && ((fd == b'2' && rest.starts_with(">&1"))
                                || (fd == b'1' && rest.starts_with(">&2")))
                        {
                            let after = idx + 3;
                            if bytes.get(after).is_some_and(|b| {
                                !b.is_ascii_whitespace()
                                    && !matches!(b, b'|' | b'&' | b';' | b'>' | b'<')
                            }) {
                                return None;
                            }
                            redirections.push(WorkspaceRedirection::FdDup);
                            idx = after;
                            continue;
                        }
                        if rest.starts_with(">(")
                            || rest.starts_with(">&")
                            || rest.starts_with(">|")
                        {
                            return None;
                        }
                        if rest.starts_with(">>") {
                            if bytes
                                .get(idx + 2)
                                .is_some_and(|b| matches!(b, b'>' | b'<' | b'&'))
                            {
                                return None;
                            }
                            idx += 2;
                        } else {
                            idx += 1;
                        }
                    } else {
                        if rest.starts_with("<<")
                            || rest.starts_with("<(")
                            || rest.starts_with("<>")
                            || rest.starts_with("<&")
                        {
                            return None;
                        }
                        idx += 1;
                    }
                    pending_redir_file = true;
                }
                c => {
                    current.push(c);
                    in_token = true;
                    idx += ch.len_utf8();
                }
            },
            Some(_) => return None,
        }
    }

    if quote.is_some()
        || !finish_token(
            &mut tokens,
            &mut redirections,
            &mut current,
            &mut in_token,
            &mut token_had_quote,
            &mut pending_redir_file,
        )
        || pending_redir_file
        || tokens.is_empty()
    {
        return None;
    }

    segments.push(WorkspaceShellSegment {
        tokens,
        redirections,
        next_sep: None,
    });
    if segments.is_empty() || segments.len() > MAX_WORKSPACE_COMMAND_SEGMENTS {
        return None;
    }
    Some(segments)
}

/// Verifies `candidate` (resolved relative to `current_dir`) remains strictly confined inside
/// `workspace_root` (`norm_root` / `canon_root`), catching lexical `..` escapes, symlink-before-`..`
/// divergence, live symlinks escaping `canon_root`, and dangling symlinks.
fn is_workspace_confined_path(
    candidate: &str,
    canon_root: &Path,
    norm_root: &Path,
    current_dir: &Path,
    allow_dev_null: bool,
) -> bool {
    use std::path::Component;
    if candidate.is_empty()
        || candidate
            .bytes()
            .any(|b| b == 0 || b == b'\n' || b == b'\r' || (b < 0x20 && b != b'\t') || b == 0x7f)
    {
        return false;
    }
    if allow_dev_null && candidate == "/dev/null" {
        return true;
    }
    if candidate.starts_with('~') || is_windows_drive_or_unc_path(candidate) {
        return false;
    }

    let p = Path::new(candidate);
    let has_parent_dir = p.components().any(|c| matches!(c, Component::ParentDir));
    let norm_target = if has_parent_dir {
        let mut cur = if p.is_absolute() {
            PathBuf::new()
        } else {
            current_dir.to_path_buf()
        };
        let mut saw_root = !p.is_absolute();
        for comp in p.components() {
            match comp {
                Component::Prefix(pr) => cur.push(pr.as_os_str()),
                Component::RootDir => {
                    cur.push(comp.as_os_str());
                    saw_root = true;
                }
                Component::CurDir => {}
                Component::ParentDir => {
                    if !saw_root || !cur.starts_with(norm_root) {
                        return false;
                    }
                    // Reject `symlink/..` divergence before lexically popping.
                    if let Ok(meta) = std::fs::symlink_metadata(&cur)
                        && meta.file_type().is_symlink()
                    {
                        return false;
                    }
                    if !cur.pop() || !cur.starts_with(norm_root) {
                        return false;
                    }
                }
                Component::Normal(seg) => {
                    cur.push(seg);
                }
            }
        }
        if !saw_root {
            return false;
        }
        cur
    } else {
        let joined = if p.is_absolute() {
            p.to_path_buf()
        } else {
            current_dir.join(p)
        };
        let Some(norm) = normalize_absolute_lexical_path(&joined) else {
            return false;
        };
        norm
    };

    if !norm_target.starts_with(norm_root) || is_protected_git_control_path(&norm_target) {
        return false;
    }

    // Canonicalize the target itself (if present) or its deepest existing ancestor to guarantee
    // neither live nor dangling symlinks escape `canon_root` or point into `.git`.
    let mut probe = norm_target.as_path();
    loop {
        match std::fs::symlink_metadata(probe) {
            Ok(_) => {
                let Ok(canon_probe) = std::fs::canonicalize(probe) else {
                    return false;
                };
                if !canon_probe.starts_with(canon_root)
                    || is_protected_git_control_path(&canon_probe)
                {
                    return false;
                }
                break;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let Some(parent) = probe.parent() else {
                    return false;
                };
                probe = parent;
            }
            Err(_) => return false,
        }
    }
    true
}

/// Resolves `raw_dir` (against `base_cwd`) as an existing, strictly workspace-confined directory
/// under `ws_path` (no `..` escape, no symlink escape). Unlike `resolve_confined_existing_dir`,
/// this permits ordinary workspace subdirectories such as `crates/auth` or `.github` under
/// bound-workspace `AutoEdit`.
fn resolve_workspace_confined_existing_dir(
    raw_dir: &str,
    ws_path: &Path,
    base_cwd: &Path,
) -> Option<PathBuf> {
    if raw_dir.is_empty() || raw_dir != raw_dir.trim() {
        return None;
    }
    let ws_str = ws_path.to_str()?;
    let canon_root = canonical_existing_workspace_root(Some(ws_str))?;
    let norm_root = normalize_absolute_lexical_path(ws_path)?;
    let norm_base = normalize_absolute_lexical_path(base_cwd)?;
    if !norm_base.starts_with(&norm_root) {
        return None;
    }
    if !is_workspace_confined_path(raw_dir, &canon_root, &norm_root, &norm_base, false) {
        return None;
    }
    let p = Path::new(raw_dir);
    let joined = if p.is_absolute() {
        p.to_path_buf()
    } else {
        norm_base.join(p)
    };
    let norm_dir = normalize_absolute_lexical_path(&joined)?;
    if !norm_dir.starts_with(&norm_root) {
        return None;
    }
    let meta = std::fs::metadata(&norm_dir).ok()?;
    if !meta.is_dir() {
        return None;
    }
    let canon_dir = std::fs::canonicalize(&norm_dir).ok()?;
    if !canon_dir.starts_with(&canon_root) {
        return None;
    }
    Some(norm_dir)
}

fn resolve_workspace_declared_cwd(
    containers: &[&Value],
    ws_path: &Path,
    cwd_keys: &[&str],
) -> Option<PathBuf> {
    let mut resolved: Option<(PathBuf, PathBuf)> = None;
    for container in containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for key in cwd_keys {
            if let Some(val) = map.get(*key)
                && !val.is_null()
            {
                let cwd_str = val.as_str()?;
                let dir = resolve_workspace_confined_existing_dir(cwd_str, ws_path, ws_path)?;
                let canon_dir = std::fs::canonicalize(&dir).ok()?;
                match &resolved {
                    None => resolved = Some((dir, canon_dir)),
                    Some((_, prev_canon)) if *prev_canon == canon_dir => {}
                    Some(_) => return None,
                }
            }
        }
    }
    match resolved {
        Some((dir, _)) => Some(dir),
        None => normalize_absolute_lexical_path(ws_path),
    }
}

fn short_flag_contains_any(tok: &str, chars: &[char]) -> bool {
    let Some(rest) = tok.strip_prefix('-') else {
        return false;
    };
    !rest.is_empty() && !rest.starts_with('-') && rest.chars().any(|c| chars.contains(&c))
}

fn is_forbidden_node_exec_flag(tok: &str) -> bool {
    matches!(tok, "--yes" | "--package" | "--call" | "--shell")
        || tok.starts_with("--yes=")
        || tok.starts_with("--package=")
        || tok.starts_with("--call=")
        || tok.starts_with("--shell=")
        || short_flag_contains_any(tok, &['y', 'p', 'c'])
}

fn is_workspace_confined_pnpm_filter(
    selector: &str,
    canon_root: &Path,
    norm_root: &Path,
    current_dir: &Path,
) -> bool {
    if selector.is_empty() {
        return false;
    }
    let core = selector
        .trim_start_matches('!')
        .trim_start_matches("...")
        .trim_start_matches('^')
        .trim_end_matches("...")
        .trim_end_matches('^');
    let core = core.split_once('[').map(|(lhs, _)| lhs).unwrap_or(core);
    if core.is_empty() {
        return false;
    }
    if core.contains('{') || core.contains('}') {
        let Some(inner) = core.strip_prefix('{').and_then(|s| s.strip_suffix('}')) else {
            return false;
        };
        if inner.is_empty() || inner.contains('{') || inner.contains('}') || inner.contains('\\') {
            return false;
        }
        return is_workspace_confined_path(inner, canon_root, norm_root, current_dir, false);
    }
    if let Some((scope, pkg)) = core.split_once('/')
        && core.starts_with('@')
        && !scope[1..].is_empty()
        && !pkg.is_empty()
        && !pkg.contains('/')
        && !core.contains('\\')
        && !core.contains("..")
        && !core.contains('~')
    {
        return true;
    }
    if core.starts_with('.')
        || core.contains('/')
        || core.contains('\\')
        || core.contains("..")
        || core.contains('~')
    {
        if core.contains('\\') {
            return false;
        }
        return is_workspace_confined_path(core, canon_root, norm_root, current_dir, false);
    }
    true
}

fn verify_workspace_git_command(
    argv: &[String],
    ws_path: &Path,
    shell_cwd: &Path,
) -> Option<(PathBuf, usize)> {
    let mut git_cwd = shell_cwd.to_path_buf();
    let mut saw_info_flag = false;
    let mut idx = 1usize;
    while idx < argv.len() {
        let tok = argv[idx].as_str();
        if tok == "-C" {
            let dir = argv.get(idx + 1)?;
            git_cwd = resolve_workspace_confined_existing_dir(dir, ws_path, &git_cwd)?;
            idx += 2;
        } else if let Some(dir) = tok.strip_prefix("-C") {
            let dir = dir.strip_prefix('=').unwrap_or(dir);
            if dir.is_empty() {
                return None;
            }
            git_cwd = resolve_workspace_confined_existing_dir(dir, ws_path, &git_cwd)?;
            idx += 1;
        } else if matches!(
            tok,
            "--no-pager"
                | "-P"
                | "--no-replace-objects"
                | "--no-lazy-fetch"
                | "--no-optional-locks"
                | "--literal-pathspecs"
                | "--glob-pathspecs"
                | "--noglob-pathspecs"
                | "--icase-pathspecs"
        ) {
            idx += 1;
        } else if matches!(tok, "--version" | "-v" | "--help" | "-h") {
            saw_info_flag = true;
            idx += 1;
        } else if tok.starts_with('-') {
            // Reject `-c`, `-p`/`--paginate`, `--config-env`, `--git-dir`, `--work-tree`,
            // `--exec-path`, `--namespace`, `--super-prefix`, `--bare`, and unknown global flags.
            return None;
        } else {
            break;
        }
    }

    if !is_workspace_git_config_safe_for_auto_edit(ws_path, &git_cwd) {
        return None;
    }

    let Some(subcmd) = argv.get(idx).map(|s| s.to_ascii_lowercase()) else {
        return saw_info_flag.then_some((git_cwd, idx));
    };
    let rest = &argv[idx + 1..];
    match subcmd.as_str() {
        "status" | "diff" | "log" | "show" | "branch" | "rev-parse" | "ls-files" | "grep"
        | "blame" | "describe" | "add" | "commit" | "checkout" | "switch" | "restore" | "stash"
        | "merge" | "rebase" | "cherry-pick" | "reset" | "rm" | "mv" | "tag" | "rev-list"
        | "symbolic-ref" | "for-each-ref" | "check-ignore" => {}
        _ => return None,
    }
    let rest_before_dd = match rest.iter().position(|a| a == "--") {
        Some(pos) => &rest[..pos],
        None => rest,
    };
    if subcmd == "rebase"
        && rest_before_dd
            .iter()
            .any(|a| short_flag_contains_any(a, &['x']) || a.starts_with("--ex"))
    {
        return None;
    }
    if matches!(subcmd.as_str(), "diff" | "log" | "show" | "stash")
        && rest_before_dd
            .iter()
            .any(|a| a.starts_with("--ext-d") || a.starts_with("--textc"))
    {
        return None;
    }
    if subcmd == "grep"
        && rest_before_dd.iter().any(|a| {
            a.starts_with("--open-files-in")
                || (!a.starts_with("-e")
                    && !a.starts_with("-f")
                    && short_flag_contains_any(a, &['O']))
        })
    {
        return None;
    }
    Some((git_cwd, idx))
}

fn verify_workspace_cargo_command(
    argv: &[String],
    ws_path: &Path,
    canon_root: &Path,
    norm_root: &Path,
    shell_cwd: &Path,
) -> Option<(PathBuf, usize)> {
    let mut cmd_cwd = shell_cwd.to_path_buf();
    let mut saw_dir_override = false;
    let mut saw_info_flag = false;
    let mut idx = 1usize;
    while idx < argv.len() {
        let tok = argv[idx].as_str();
        if tok == "-C" {
            if saw_dir_override {
                return None;
            }
            let dir = argv.get(idx + 1)?;
            cmd_cwd = resolve_workspace_confined_existing_dir(dir, ws_path, &cmd_cwd)?;
            saw_dir_override = true;
            idx += 2;
        } else if let Some(dir) = tok.strip_prefix("-C") {
            let dir = dir.strip_prefix('=').unwrap_or(dir);
            if saw_dir_override || dir.is_empty() {
                return None;
            }
            cmd_cwd = resolve_workspace_confined_existing_dir(dir, ws_path, &cmd_cwd)?;
            saw_dir_override = true;
            idx += 1;
        } else if matches!(tok, "--manifest-path" | "--target-dir") {
            let p = argv.get(idx + 1)?;
            if !is_workspace_confined_path(p, canon_root, norm_root, &cmd_cwd, false) {
                return None;
            }
            idx += 2;
        } else if let Some(p) = tok
            .strip_prefix("--manifest-path=")
            .or_else(|| tok.strip_prefix("--target-dir="))
        {
            if !is_workspace_confined_path(p, canon_root, norm_root, &cmd_cwd, false) {
                return None;
            }
            idx += 1;
        } else if tok == "--color" {
            let val = argv.get(idx + 1)?;
            if !matches!(val.as_str(), "auto" | "always" | "never") {
                return None;
            }
            idx += 2;
        } else if let Some(val) = tok.strip_prefix("--color=") {
            if !matches!(val, "auto" | "always" | "never") {
                return None;
            }
            idx += 1;
        } else if matches!(
            tok,
            "--locked" | "--frozen" | "--offline" | "-q" | "--quiet" | "-v" | "-vv" | "--verbose"
        ) {
            idx += 1;
        } else if matches!(tok, "--version" | "-V" | "--help" | "-h") {
            saw_info_flag = true;
            idx += 1;
        } else if tok.starts_with('-') || tok.starts_with('+') {
            return None;
        } else {
            break;
        }
    }

    let Some(subcmd) = argv.get(idx).map(|s| s.to_ascii_lowercase()) else {
        return saw_info_flag.then_some((cmd_cwd, idx));
    };
    if !matches!(
        subcmd.as_str(),
        "test"
            | "check"
            | "clippy"
            | "fmt"
            | "build"
            | "bench"
            | "doc"
            | "metadata"
            | "tree"
            | "clean"
            | "nextest"
            | "verify-project"
    ) {
        return None;
    }

    let rest = &argv[idx + 1..];
    let mut r_idx = 0usize;
    while r_idx < rest.len() {
        let a = rest[r_idx].as_str();
        if a == "--" {
            break;
        }
        if a == "--config" || a.starts_with("--config=") || a == "-Z" || a.starts_with("-Z") {
            return None;
        }
        if matches!(a, "--manifest-path" | "--target-dir") {
            let p = rest.get(r_idx + 1)?;
            if !is_workspace_confined_path(p, canon_root, norm_root, &cmd_cwd, false) {
                return None;
            }
            r_idx += 2;
            continue;
        }
        if let Some(p) = a
            .strip_prefix("--manifest-path=")
            .or_else(|| a.strip_prefix("--target-dir="))
            && !is_workspace_confined_path(p, canon_root, norm_root, &cmd_cwd, false)
        {
            return None;
        }
        r_idx += 1;
    }
    Some((cmd_cwd, idx))
}

fn verify_workspace_node_pm_command(
    argv: &[String],
    ws_path: &Path,
    canon_root: &Path,
    norm_root: &Path,
    shell_cwd: &Path,
    depth: usize,
) -> Option<(PathBuf, usize)> {
    let mut cmd_cwd = shell_cwd.to_path_buf();
    let mut saw_dir_override = false;
    let mut saw_info_flag = false;
    let mut global_filters: Vec<&str> = Vec::new();
    let mut idx = 1usize;
    while idx < argv.len() {
        let tok = argv[idx].as_str();
        if matches!(tok, "--dir" | "-C" | "--prefix") {
            if saw_dir_override {
                return None;
            }
            let dir = argv.get(idx + 1)?;
            cmd_cwd = resolve_workspace_confined_existing_dir(dir, ws_path, &cmd_cwd)?;
            saw_dir_override = true;
            idx += 2;
        } else if let Some(dir) = tok
            .strip_prefix("--dir=")
            .or_else(|| tok.strip_prefix("--prefix="))
            .or_else(|| {
                tok.strip_prefix("-C")
                    .map(|d| d.strip_prefix('=').unwrap_or(d))
            })
        {
            if saw_dir_override || dir.is_empty() {
                return None;
            }
            cmd_cwd = resolve_workspace_confined_existing_dir(dir, ws_path, &cmd_cwd)?;
            saw_dir_override = true;
            idx += 1;
        } else if matches!(tok, "--filter" | "--filter-prod" | "-F") {
            global_filters.push(argv.get(idx + 1)?.as_str());
            idx += 2;
        } else if let Some(sel) = tok
            .strip_prefix("--filter=")
            .or_else(|| tok.strip_prefix("--filter-prod="))
            .or_else(|| tok.strip_prefix("-F="))
        {
            global_filters.push(sel);
            idx += 1;
        } else if matches!(tok, "--loglevel" | "--reporter") {
            let val = argv.get(idx + 1)?;
            if val.is_empty()
                || val.contains('/')
                || val.contains('\\')
                || val.contains("..")
                || val.contains('~')
            {
                return None;
            }
            idx += 2;
        } else if let Some(val) = tok
            .strip_prefix("--loglevel=")
            .or_else(|| tok.strip_prefix("--reporter="))
        {
            if val.is_empty()
                || val.contains('/')
                || val.contains('\\')
                || val.contains("..")
                || val.contains('~')
            {
                return None;
            }
            idx += 1;
        } else if matches!(
            tok,
            "--workspace-root"
                | "-w"
                | "--silent"
                | "-s"
                | "--quiet"
                | "-q"
                | "--if-present"
                | "--recursive"
                | "-r"
                | "--offline"
                | "--frozen-lockfile"
                | "--prefer-offline"
                | "--color"
                | "--no-color"
        ) {
            idx += 1;
        } else if matches!(tok, "--version" | "-v" | "--help" | "-h") {
            saw_info_flag = true;
            idx += 1;
        } else if tok.starts_with('-') {
            return None;
        } else {
            break;
        }
    }

    for sel in global_filters {
        if !is_workspace_confined_pnpm_filter(sel, canon_root, norm_root, &cmd_cwd) {
            return None;
        }
    }

    let Some(subcmd) = argv.get(idx).map(|s| s.to_ascii_lowercase()) else {
        return saw_info_flag.then_some((cmd_cwd, idx));
    };
    if !matches!(
        subcmd.as_str(),
        "test"
            | "typecheck"
            | "build"
            | "lint"
            | "fmt"
            | "format"
            | "check"
            | "vitest"
            | "tsc"
            | "eslint"
            | "prettier"
            | "biome"
            | "run"
            | "exec"
    ) {
        return None;
    }

    let rest = &argv[idx + 1..];
    let mut r_i = 0usize;
    while r_i < rest.len() {
        let a = rest[r_i].as_str();
        if a == "--" {
            break;
        }
        if matches!(
            a,
            "-g" | "--global"
                | "--userconfig"
                | "--globalconfig"
                | "--script-shell"
                | "--registry"
                | "--cache"
                | "--store-dir"
                | "-C"
                | "--dir"
                | "--prefix"
        ) || a.starts_with("--userconfig=")
            || a.starts_with("--globalconfig=")
            || a.starts_with("--script-shell=")
            || a.starts_with("--registry=")
            || a.starts_with("--cache=")
            || a.starts_with("--store-dir=")
            || a.starts_with("--dir=")
            || a.starts_with("--prefix=")
            || a.starts_with("-C")
        {
            return None;
        }
        if matches!(a, "--filter" | "--filter-prod" | "-F") {
            let sel = rest.get(r_i + 1)?;
            if !is_workspace_confined_pnpm_filter(sel, canon_root, norm_root, &cmd_cwd) {
                return None;
            }
            r_i += 2;
            continue;
        }
        if let Some(sel) = a
            .strip_prefix("--filter=")
            .or_else(|| a.strip_prefix("--filter-prod="))
            .or_else(|| a.strip_prefix("-F="))
            .or_else(|| a.strip_prefix("-F").filter(|s| !s.is_empty()))
            && !is_workspace_confined_pnpm_filter(sel, canon_root, norm_root, &cmd_cwd)
        {
            return None;
        }
        r_i += 1;
    }

    if subcmd == "run" {
        let mut r_idx = 0usize;
        while r_idx < rest.len() {
            let tok = rest[r_idx].as_str();
            if matches!(tok, "--filter" | "--filter-prod" | "-F") {
                let _ = rest.get(r_idx + 1)?;
                r_idx += 2;
            } else if tok.starts_with("--filter=")
                || tok.starts_with("--filter-prod=")
                || tok.starts_with("-F=")
                || tok.starts_with("--workspace-concurrency=")
                || matches!(
                    tok,
                    "--if-present"
                        | "-s"
                        | "--silent"
                        | "--parallel"
                        | "--stream"
                        | "-r"
                        | "--recursive"
                )
            {
                r_idx += 1;
            } else if tok.starts_with('-') {
                return None;
            } else {
                break;
            }
        }
        let script = rest.get(r_idx)?.as_str();
        let script_lower = script.to_ascii_lowercase();
        if script.is_empty()
            || script.contains('/')
            || script.contains('\\')
            || script.contains("..")
            || WORKSPACE_FORBIDDEN_NODE_SCRIPTS.contains(&script_lower.as_str())
            || WORKSPACE_FORBIDDEN_NODE_SCRIPT_SUBSTRINGS
                .iter()
                .any(|bad| script_lower.contains(bad))
        {
            return None;
        }
    } else if subcmd == "exec" {
        if depth >= 1 {
            return None;
        }
        if rest
            .iter()
            .take_while(|a| a.as_str() != "--")
            .any(|a| is_forbidden_node_exec_flag(a))
        {
            return None;
        }
        let mut r_idx = 0usize;
        if rest.get(r_idx).map(String::as_str) == Some("--") {
            r_idx += 1;
        }
        let exec_argv = &rest[r_idx..];
        let exec_name = exec_argv.first()?.to_ascii_lowercase();
        if WORKSPACE_FORBIDDEN_NODE_SCRIPTS.contains(&exec_name.as_str()) {
            return None;
        }
        let mut sub_cwd = cmd_cwd.clone();
        if !verify_workspace_confined_segment_argv_inner(
            exec_argv,
            &[],
            None,
            None,
            false,
            false,
            ws_path,
            canon_root,
            norm_root,
            &mut sub_cwd,
            depth + 1,
        ) {
            return None;
        }
        return Some((cmd_cwd, argv.len()));
    }
    Some((cmd_cwd, idx))
}

fn verify_workspace_npx_command(argv: &[String]) -> bool {
    if argv
        .iter()
        .skip(1)
        .take_while(|a| a.as_str() != "--")
        .any(|a| is_forbidden_node_exec_flag(a))
    {
        return false;
    }
    let mut saw_no_install_or_offline = false;
    let mut idx = 1usize;
    while idx < argv.len() {
        let tok = argv[idx].as_str();
        if matches!(tok, "--no-install" | "--offline") {
            saw_no_install_or_offline = true;
            idx += 1;
        } else if matches!(tok, "--no" | "--quiet" | "-q") {
            idx += 1;
        } else if tok == "--" {
            idx += 1;
            break;
        } else if tok.starts_with('-') {
            return false;
        } else {
            break;
        }
    }
    saw_no_install_or_offline
        && argv.get(idx).is_some_and(|tool| {
            matches!(
                tool.as_str(),
                "vitest" | "tsc" | "eslint" | "prettier" | "biome"
            )
        })
}

fn verify_workspace_go_command(argv: &[String]) -> bool {
    let Some(subcmd) = argv.get(1).map(String::as_str) else {
        return false;
    };
    let rest = match subcmd {
        "test" | "build" | "vet" | "fmt" | "doc" | "list" | "version" => &argv[2..],
        "mod" => match argv.get(2).map(String::as_str) {
            Some("tidy" | "verify" | "graph") => &argv[3..],
            _ => return false,
        },
        _ => return false,
    };
    !rest.iter().any(|a| {
        let Some(flag) = a.strip_prefix("--").or_else(|| a.strip_prefix('-')) else {
            return false;
        };
        let name = flag.split_once('=').map(|(lhs, _)| lhs).unwrap_or(flag);
        matches!(name, "exec" | "toolexec" | "vettool")
    })
}

fn is_workspace_token_confined(
    tok: &str,
    prev_flag: Option<&str>,
    canon_root: &Path,
    norm_root: &Path,
    current_dir: &Path,
) -> bool {
    use std::path::Component;
    if tok.starts_with('~') || is_windows_drive_or_unc_path(tok) {
        return false;
    }

    if let Some(flag) = prev_flag {
        let allow_dev_null = matches!(flag, "-o" | "--output" | "-f" | "--file" | "-i" | "--input");
        if !is_workspace_confined_path(tok, canon_root, norm_root, current_dir, allow_dev_null) {
            return false;
        }
        // If a flag like `-f` (boolean in `cp -f`, `rm -f`) was followed by another flag token
        // (e.g., `cp -f -t../ Cargo.toml`), continue into flag validation instead of returning early.
        if !tok.starts_with('-') || tok == "-" {
            return true;
        }
    }

    if let Some(after_dash) = tok.strip_prefix('-') {
        if let Some((flag, rhs)) = tok.split_once('=') {
            if rhs.is_empty() {
                return true;
            }
            if rhs.starts_with('~') || is_windows_drive_or_unc_path(rhs) {
                return false;
            }
            let rhs_has_parent = Path::new(rhs)
                .components()
                .any(|c| matches!(c, Component::ParentDir));
            if rhs.starts_with('/')
                || rhs_has_parent
                || rhs.contains('/')
                || rhs.contains('\\')
                || WORKSPACE_PATH_FLAGS.contains(&flag)
                || std::fs::symlink_metadata(current_dir.join(rhs)).is_ok()
            {
                return is_workspace_confined_path(rhs, canon_root, norm_root, current_dir, true);
            }
            return true;
        }
        if !tok.starts_with("--") && tok.len() > 2 {
            // Reject any short-flag token containing path separators, `..`, or `~` unconditionally
            // BEFORE prefix stripping (blocks bundled escapes like `-ft/tmp`, `-fo/tmp/pwn`,
            // `-if/etc/passwd`).
            if after_dash.contains('/')
                || after_dash.contains('\\')
                || after_dash.contains("..")
                || after_dash.contains('~')
            {
                return false;
            }
            // Validate single-flag attached path values (e.g., `-tsymlink_dir`, `-osymlink`,
            // `-fsymlink`) strictly including symlink checks.
            for prefix in ["-t", "-T", "-C", "-f", "-o", "-i", "-d"] {
                if let Some(rest) = tok.strip_prefix(prefix) {
                    let allow_dev_null = matches!(prefix, "-f" | "-o" | "-i");
                    return is_workspace_confined_path(
                        rest,
                        canon_root,
                        norm_root,
                        current_dir,
                        allow_dev_null,
                    );
                }
            }
        } else if tok.starts_with("--")
            && (tok.contains('/') || tok.contains('\\') || tok.contains("..") || tok.contains('~'))
        {
            return false;
        }
        return true;
    }

    if tok.starts_with('/') {
        return is_workspace_confined_path(tok, canon_root, norm_root, current_dir, true);
    }
    let has_parent_dir = Path::new(tok)
        .components()
        .any(|c| matches!(c, Component::ParentDir));
    if has_parent_dir {
        return is_workspace_confined_path(tok, canon_root, norm_root, current_dir, false);
    }
    // Check revision-qualified specs like `HEAD:/etc/passwd` or `HEAD:../secret`.
    if let Some((_, rhs)) = tok.split_once(':')
        && !rhs.is_empty()
        && (rhs.starts_with('/')
            || rhs.starts_with('~')
            || Path::new(rhs)
                .components()
                .any(|c| matches!(c, Component::ParentDir)))
        && !is_workspace_confined_path(rhs, canon_root, norm_root, current_dir, false)
    {
        return false;
    }
    if is_protected_git_control_path(Path::new(tok))
        || tok.contains('/')
        || std::fs::symlink_metadata(current_dir.join(tok)).is_ok()
    {
        return is_workspace_confined_path(tok, canon_root, norm_root, current_dir, false);
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn verify_workspace_confined_segment_argv_inner(
    argv: &[String],
    redirections: &[WorkspaceRedirection],
    prev_sep: Option<WorkspaceSegmentSeparator>,
    next_sep: Option<WorkspaceSegmentSeparator>,
    saw_or: bool,
    has_later_semi_or_or: bool,
    ws_path: &Path,
    canon_root: &Path,
    norm_root: &Path,
    shell_cwd: &mut PathBuf,
    depth: usize,
) -> bool {
    let Some(raw_exec) = argv.first() else {
        return false;
    };
    // Require a bare allowlisted command name (no path separators, env assignments, flags, or `~`).
    if raw_exec.is_empty()
        || raw_exec.contains('/')
        || raw_exec.contains('\\')
        || raw_exec.contains('=')
        || raw_exec.starts_with('-')
        || raw_exec.starts_with('~')
        || is_windows_drive_or_unc_path(raw_exec)
    {
        return false;
    }

    // Track `cd` / `pushd` strictly when shell `cwd` remains unambiguous across operators.
    // Require `cd`/`pushd` to only chain via `&&` (no `;`/`||`/`|` after, no later `;`/`||` that
    // could execute in the old `cwd` if `cd`/`pushd` fails at runtime, and no bare trailing `; cd`).
    if matches!(raw_exec.as_str(), "cd" | "pushd") {
        if depth > 0
            || !redirections.is_empty()
            || saw_or
            || has_later_semi_or_or
            || matches!(
                prev_sep,
                Some(WorkspaceSegmentSeparator::Or | WorkspaceSegmentSeparator::Pipe)
            )
            || matches!(next_sep, Some(WorkspaceSegmentSeparator::Pipe))
            || (prev_sep == Some(WorkspaceSegmentSeparator::Semi) && next_sep.is_none())
        {
            return false;
        }
        let target = match argv {
            [_, dir] if !dir.starts_with('-') => dir.as_str(),
            [_, sep, dir] if sep == "--" && !dir.is_empty() => dir.as_str(),
            _ => return false,
        };
        let Some(next_dir) = resolve_workspace_confined_existing_dir(target, ws_path, shell_cwd)
        else {
            return false;
        };
        *shell_cwd = next_dir;
        return true;
    }

    // Explicit safe command & subcommand allowlist. Per-command directory overrides (`-C`,
    // `--dir`, `--prefix`) compute `cmd_cwd` WITHOUT mutating `shell_cwd`, and return the
    // post-pass start index so already-validated pre-subcommand overrides are not re-evaluated
    // against the updated `cmd_cwd`.
    let (cmd_cwd, post_pass_start) = match raw_exec.as_str() {
        "cargo" => {
            let Some(res) =
                verify_workspace_cargo_command(argv, ws_path, canon_root, norm_root, shell_cwd)
            else {
                return false;
            };
            res
        }
        "rustc" | "rustfmt" | "clippy-driver" => {
            if argv.iter().skip(1).any(|a| a.starts_with('@')) {
                return false;
            }
            if matches!(raw_exec.as_str(), "rustc" | "clippy-driver")
                && argv.iter().skip(1).any(|a| {
                    a.starts_with("-C")
                        || a == "--codegen"
                        || a.starts_with("--codegen=")
                        || a.starts_with("-Z")
                })
            {
                return false;
            }
            (shell_cwd.clone(), 1)
        }
        "npm" | "pnpm" | "yarn" => {
            let Some(res) = verify_workspace_node_pm_command(
                argv, ws_path, canon_root, norm_root, shell_cwd, depth,
            ) else {
                return false;
            };
            res
        }
        "npx" => {
            if !verify_workspace_npx_command(argv) {
                return false;
            }
            (shell_cwd.clone(), 1)
        }
        "vitest" | "tsc" | "eslint" | "prettier" | "biome" | "pytest" => (shell_cwd.clone(), 1),
        "go" => {
            if !verify_workspace_go_command(argv) {
                return false;
            }
            (shell_cwd.clone(), 1)
        }
        "git" => {
            let Some(res) = verify_workspace_git_command(argv, ws_path, shell_cwd) else {
                return false;
            };
            res
        }
        exec if WORKSPACE_SAFE_FILE_COMMANDS.contains(&exec) => {
            let args_before_dd: &[String] = match argv[1..].iter().position(|a| a == "--") {
                Some(pos) => &argv[1..1 + pos],
                None => &argv[1..],
            };
            let flag_slice = if exec == "find" {
                &argv[1..]
            } else {
                args_before_dd
            };
            let check_lh_cluster = matches!(
                exec,
                "ls" | "rg" | "grep" | "find" | "cp" | "stat" | "file" | "tree" | "diff"
            );
            for a in flag_slice {
                let s = a.as_str();
                if matches!(s, "-L" | "-H" | "--follow")
                    || s.starts_with("--follow=")
                    || s.starts_with("--deref")
                {
                    return false;
                }
                if check_lh_cluster {
                    let is_single_attached_val =
                        (exec == "cp" && s.starts_with("-t") && s.len() > 2)
                            || (matches!(exec, "grep" | "rg")
                                && (s.starts_with("-f") || s.starts_with("-e"))
                                && s.len() > 2);
                    if !is_single_attached_val && short_flag_contains_any(s, &['L', 'H']) {
                        return false;
                    }
                }
                match exec {
                    "find"
                        if matches!(
                            s,
                            "-exec" | "-execdir" | "-ok" | "-okdir" | "-fls" | "-follow"
                        ) || s.starts_with("-fprint") =>
                    {
                        return false;
                    }
                    "cp" if s.starts_with("--sym")
                        || s == "--link"
                        || (!s.starts_with("-t")
                            && (short_flag_contains_any(s, &['s', 'l'])
                                || (s.len() > 2 && short_flag_contains_any(s, &['t'])))) =>
                    {
                        return false;
                    }
                    "mv" if s.len() > 2
                        && !s.starts_with("-t")
                        && short_flag_contains_any(s, &['t']) =>
                    {
                        return false;
                    }
                    "rg" if matches!(s, "--pre" | "--pre-glob")
                        || s.starts_with("--pre=")
                        || s.starts_with("--pre-glob=")
                        || (s.len() > 2
                            && !s.starts_with("-f")
                            && !s.starts_with("-e")
                            && short_flag_contains_any(s, &['f'])) =>
                    {
                        return false;
                    }
                    "grep"
                        if (!s.starts_with("-f")
                            && !s.starts_with("-e")
                            && (short_flag_contains_any(s, &['R'])
                                || (s.len() > 2 && short_flag_contains_any(s, &['f'])))) =>
                    {
                        return false;
                    }
                    "sort"
                        if s.starts_with("--comp")
                            || (s.len() > 2
                                && !s.starts_with("-o")
                                && !s.starts_with("-T")
                                && short_flag_contains_any(s, &['o', 'T'])) =>
                    {
                        return false;
                    }
                    "tree" if short_flag_contains_any(s, &['l']) => {
                        return false;
                    }
                    _ => {}
                }
            }
            if exec == "diff" {
                let has_no_deref = args_before_dd.iter().any(|a| a == "--no-dereference");
                if !has_no_deref
                    && args_before_dd
                        .iter()
                        .any(|a| a == "--recursive" || short_flag_contains_any(a, &['r']))
                {
                    return false;
                }
            }
            (shell_cwd.clone(), 1)
        }
        // Any executable not explicitly allowlisted escalates for owner approval.
        _ => return false,
    };

    let mut pending_path_flag: Option<&str> = None;
    for tok in &argv[post_pass_start..] {
        if !is_workspace_token_confined(tok, pending_path_flag, canon_root, norm_root, &cmd_cwd) {
            return false;
        }
        if WORKSPACE_PATH_FLAGS.contains(&tok.as_str()) {
            pending_path_flag = Some(tok.as_str());
        } else if pending_path_flag.is_some() {
            pending_path_flag = None;
        }
    }

    // Shell redirections are opened by the shell relative to `shell_cwd`, NEVER `cmd_cwd`.
    for redir in redirections {
        if let WorkspaceRedirection::File(path) = redir
            && !is_workspace_confined_path(path, canon_root, norm_root, shell_cwd, true)
        {
            return false;
        }
    }

    true
}

fn verify_and_extract_workspace_command_segments(
    command: &str,
    workspace_root: &Path,
    command_cwd: Option<&Path>,
) -> Option<Vec<WorkspaceShellSegment>> {
    let ws_str = workspace_root.to_str()?;
    let canon_root = canonical_existing_workspace_root(Some(ws_str))?;
    let norm_root = normalize_absolute_lexical_path(workspace_root)?;
    let mut shell_cwd = match command_cwd {
        Some(cwd) => {
            let cwd_str = cwd.to_str()?;
            resolve_workspace_confined_existing_dir(cwd_str, workspace_root, workspace_root)?
        }
        None => norm_root.clone(),
    };

    let outer_segments = parse_workspace_confined_shell_segments(command)?;
    let segments = if outer_segments.len() == 1
        && outer_segments[0].redirections.is_empty()
        && is_workspace_single_level_shell_wrapper(&outer_segments[0].tokens)
    {
        let inner = outer_segments[0].tokens[2].as_str();
        parse_workspace_confined_shell_segments(inner)?
    } else {
        outer_segments
    };

    let mut prev_sep: Option<WorkspaceSegmentSeparator> = None;
    let mut saw_or = false;
    for (idx, seg) in segments.iter().enumerate() {
        let has_later_semi_or_or = segments[idx..].iter().any(|s| {
            matches!(
                s.next_sep,
                Some(WorkspaceSegmentSeparator::Semi | WorkspaceSegmentSeparator::Or)
            )
        });
        if !verify_workspace_confined_segment_argv_inner(
            &seg.tokens,
            &seg.redirections,
            prev_sep,
            seg.next_sep,
            saw_or,
            has_later_semi_or_or,
            workspace_root,
            &canon_root,
            &norm_root,
            &mut shell_cwd,
            0,
        ) {
            return None;
        }
        if seg.next_sep == Some(WorkspaceSegmentSeparator::Or) {
            saw_or = true;
        }
        prev_sep = seg.next_sep;
    }
    Some(segments)
}

/// Fail-closed verifier for workspace-confined shell commands under bound-workspace `AutoEdit`.
fn is_workspace_confined_shell_command(
    command: &str,
    workspace_root: &Path,
    command_cwd: Option<&Path>,
) -> bool {
    verify_and_extract_workspace_command_segments(command, workspace_root, command_cwd).is_some()
}

fn is_workspace_confined_shell_argv(
    argv: &[String],
    workspace_root: &Path,
    command_cwd: Option<&Path>,
) -> bool {
    if argv.is_empty() {
        return false;
    }
    if is_workspace_single_level_shell_wrapper(argv) {
        return is_workspace_confined_shell_command(argv[2].as_str(), workspace_root, command_cwd);
    }
    let Some(ws_str) = workspace_root.to_str() else {
        return false;
    };
    let Some(canon_root) = canonical_existing_workspace_root(Some(ws_str)) else {
        return false;
    };
    let Some(norm_root) = normalize_absolute_lexical_path(workspace_root) else {
        return false;
    };
    let mut shell_cwd = match command_cwd {
        Some(cwd) => {
            let Some(cwd_str) = cwd.to_str() else {
                return false;
            };
            let Some(dir) =
                resolve_workspace_confined_existing_dir(cwd_str, workspace_root, workspace_root)
            else {
                return false;
            };
            dir
        }
        None => norm_root.clone(),
    };
    verify_workspace_confined_segment_argv_inner(
        argv,
        &[],
        None,
        None,
        false,
        false,
        workspace_root,
        &canon_root,
        &norm_root,
        &mut shell_cwd,
        0,
    )
}

fn verify_and_extract_workspace_command_value_programs(
    val: &Value,
    workspace_root: &Path,
    command_cwd: Option<&Path>,
) -> Option<Vec<String>> {
    match val {
        Value::String(s) => {
            let segs =
                verify_and_extract_workspace_command_segments(s, workspace_root, command_cwd)?;
            Some(
                segs.into_iter()
                    .filter_map(|seg| {
                        seg.tokens.first().map(|p| {
                            Path::new(p)
                                .file_name()
                                .map(|n| n.to_string_lossy().into_owned())
                                .unwrap_or_else(|| p.clone())
                        })
                    })
                    .collect(),
            )
        }
        Value::Array(arr) if !arr.is_empty() => {
            let mut argv = Vec::with_capacity(arr.len());
            for item in arr {
                argv.push(item.as_str()?.to_string());
            }
            if is_workspace_single_level_shell_wrapper(&argv) {
                let segs = verify_and_extract_workspace_command_segments(
                    argv[2].as_str(),
                    workspace_root,
                    command_cwd,
                )?;
                return Some(
                    segs.into_iter()
                        .filter_map(|seg| {
                            seg.tokens.first().map(|p| {
                                Path::new(p)
                                    .file_name()
                                    .map(|n| n.to_string_lossy().into_owned())
                                    .unwrap_or_else(|| p.clone())
                            })
                        })
                        .collect(),
                );
            }
            if !is_workspace_confined_shell_argv(&argv, workspace_root, command_cwd) {
                return None;
            }
            let prog = Path::new(&argv[0])
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| argv[0].clone());
            Some(vec![prog])
        }
        _ => None,
    }
}

/// Fail-closed verifier for ACP shell/command `session/request_permission` requests under
/// bound-workspace `AutoEdit` and OS-sandboxed bound-workspace `AutoApprove`.
fn is_workspace_confined_acp_command_permission_request(
    params: &Value,
    tool_kind: &str,
    runtime_kind: RuntimeKind,
    workspace_root: Option<&str>,
) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    let Some(canon_root) = canonical_existing_workspace_root(Some(ws_str)) else {
        return false;
    };
    let ws_path = Path::new(ws_str.trim());
    let Some(norm_root) = normalize_absolute_lexical_path(ws_path) else {
        return false;
    };

    if contains_whitespace_padded_key(params) || acp_permission_looks_like_mcp(params, tool_kind) {
        return false;
    }
    let lower_kind = tool_kind.trim().to_ascii_lowercase();
    if !matches!(
        lower_kind.as_str(),
        "execute" | "terminal" | "command" | "shell" | "run_command"
    ) {
        return false;
    }
    let Some(params_map) = params.as_object() else {
        return false;
    };
    if params_map.get("args").is_some_and(|v| !v.is_null()) {
        return false;
    }
    let tc_val = params.get("toolCall");
    if tc_val.is_some_and(Value::is_array) {
        return false;
    }
    let mut tool_calls = Vec::new();
    collect_object_values(tc_val, &mut tool_calls);
    if tool_calls.is_empty() {
        return false;
    }

    let mut normalized_inputs: Vec<Value> = Vec::new();
    let mut cursor_allowlist_names: Option<Vec<String>> = None;
    for tc in &tool_calls {
        if let Some(su) = tc.get("sessionUpdate")
            && !su.is_null()
            && !matches!(su.as_str(), Some("tool_call" | "tool_call_update"))
        {
            return false;
        }
        if runtime_kind == RuntimeKind::CursorCloud {
            match parse_cursor_allowlist_descriptor_content(tc.get("content")) {
                Ok(Some(names)) => cursor_allowlist_names = Some(names),
                Ok(None) => {}
                Err(()) => return false,
            }
        } else if let Some(content) = tc.get("content")
            && !content.is_null()
            && !content.as_array().is_some_and(Vec::is_empty)
        {
            return false;
        }
        if let Some(args_val) = tc.get("args")
            && !args_val.is_null()
        {
            if !args_val.is_object() || contains_whitespace_padded_key(args_val) {
                return false;
            }
            normalized_inputs.push(args_val.clone());
        }
    }
    for container in std::iter::once(params).chain(tool_calls.iter().copied()) {
        for input_key in ["rawInput", "input"] {
            let Some(raw_val) = container.get(input_key) else {
                continue;
            };
            if raw_val.is_null() {
                continue;
            }
            let (objs, had_err) = normalize_acp_raw_input_objects(Some(raw_val));
            if had_err || objs.is_empty() {
                return false;
            }
            for obj in objs {
                if contains_whitespace_padded_key(&obj) {
                    return false;
                }
                normalized_inputs.push(obj);
            }
        }
    }

    let mut containers: Vec<&Value> =
        Vec::with_capacity(1 + tool_calls.len() + normalized_inputs.len());
    containers.push(params);
    containers.extend(tool_calls.iter().copied());
    containers.extend(normalized_inputs.iter());

    // Validate declared tool names against native execute names.
    for container in &containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for key in ["toolName", "name", "tool", "ToolName", "tool_name"] {
            if let Some(val) = map.get(key)
                && !val.is_null()
            {
                let Some(name_str) = val.as_str() else {
                    return false;
                };
                let trimmed = name_str.trim();
                if !trimmed.is_empty()
                    && !ALLOWED_NATIVE_EXECUTE_TOOL_NAMES
                        .contains(&trimmed.to_ascii_lowercase().as_str())
                {
                    return false;
                }
            }
        }
    }

    if !object_non_null_keys_allowed(
        params_map,
        ALLOWED_ACP_READ_ONLY_COMMAND_KEYS,
        &["sessionId", "toolCall", "options", "rawInput", "input"],
    ) {
        return false;
    }
    for tc in &tool_calls {
        let Some(tc_map) = tc.as_object() else {
            return false;
        };
        if !object_non_null_keys_allowed(
            tc_map,
            ALLOWED_ACP_READ_ONLY_COMMAND_KEYS,
            &[
                "toolName",
                "tool",
                "rawInput",
                "input",
                "args",
                "sessionUpdate",
                "content",
            ],
        ) {
            return false;
        }
    }
    for raw_in in &normalized_inputs {
        let Some(in_map) = raw_in.as_object() else {
            return false;
        };
        if !object_non_null_keys_allowed(in_map, ALLOWED_ACP_READ_ONLY_COMMAND_KEYS, &[]) {
            return false;
        }
    }
    if !validate_read_only_command_metadata_values(&containers) {
        return false;
    }

    let Some(effective_cwd) =
        resolve_workspace_declared_cwd(&containers, ws_path, ACP_READ_ONLY_CWD_KEYS)
    else {
        return false;
    };
    if is_protected_git_control_path(&effective_cwd) {
        return false;
    }
    let Ok(canon_effective_cwd) = std::fs::canonicalize(&effective_cwd) else {
        return false;
    };
    if is_protected_git_control_path(&canon_effective_cwd)
        || effective_cwd
            .to_str()
            .is_none_or(|s| is_path_protected_git_control_target(s, ws_path))
    {
        return false;
    }

    let cursor_backtick_title = if runtime_kind == RuntimeKind::CursorCloud {
        tool_calls
            .first()
            .and_then(|tc| tc.get("title"))
            .and_then(Value::as_str)
            .and_then(|t| t.strip_prefix('`').and_then(|s| s.strip_suffix('`')))
    } else {
        None
    };

    let mut found_command = false;
    let mut verified_programs_intersection: Option<Vec<String>> = None;
    for container in &containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = map.get(*key)
                && !val.is_null()
            {
                if let Some(expected_cmd) = cursor_backtick_title
                    && val.as_str() != Some(expected_cmd)
                {
                    return false;
                }
                let Some(programs) = verify_and_extract_workspace_command_value_programs(
                    val,
                    ws_path,
                    Some(&effective_cwd),
                ) else {
                    return false;
                };
                verified_programs_intersection = match verified_programs_intersection {
                    None => Some(programs),
                    Some(prev) => Some(prev.into_iter().filter(|p| programs.contains(p)).collect()),
                };
                found_command = true;
            }
        }
    }
    if !found_command {
        return false;
    }
    if let Some(ref allowlist_names) = cursor_allowlist_names {
        let Some(ref verified_programs) = verified_programs_intersection else {
            return false;
        };
        if !allowlist_names
            .iter()
            .all(|name| verified_programs.contains(name))
        {
            return false;
        }
    }

    let Some(extracted_paths) =
        extract_read_only_container_paths(&containers, ws_path, &effective_cwd)
    else {
        return false;
    };
    for (p, p_cwd) in &extracted_paths {
        if !is_workspace_confined_path(p, &canon_root, &norm_root, p_cwd, false)
            || is_path_protected_git_control_target(p, p_cwd)
        {
            return false;
        }
    }
    true
}

/// Fail-closed verifier for Codex `item/commandExecution/requestApproval` payloads under
/// bound-workspace `AutoEdit`.
fn is_workspace_confined_codex_command_approval_for_turn(
    params: &Value,
    workspace_root: Option<&str>,
    expected_thread_id: Option<&str>,
    expected_turn_id: Option<&str>,
) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    let Some(canon_root) = canonical_existing_workspace_root(Some(ws_str)) else {
        return false;
    };
    let ws_path = Path::new(ws_str.trim());
    let Some(norm_root) = normalize_absolute_lexical_path(ws_path) else {
        return false;
    };

    if contains_whitespace_padded_key(params) {
        return false;
    }
    let Some(map) = params.as_object() else {
        return false;
    };
    if !object_non_null_keys_allowed(
        map,
        ALLOWED_CODEX_READ_ONLY_COMMAND_KEYS,
        &[
            "threadId",
            "turnId",
            "itemId",
            "rawInput",
            "input",
            "startedAtMs",
            "environmentId",
            "commandActions",
            "proposedExecpolicyAmendment",
            "availableDecisions",
        ],
    ) {
        return false;
    }

    let mut nested_inputs: Vec<Value> = Vec::new();
    for input_key in ["rawInput", "input"] {
        let Some(raw_val) = map.get(input_key) else {
            continue;
        };
        if raw_val.is_null() {
            continue;
        }
        let Some(obj) = raw_val.as_object() else {
            return false;
        };
        if contains_whitespace_padded_key(raw_val)
            || !object_non_null_keys_allowed(obj, ALLOWED_CODEX_READ_ONLY_COMMAND_KEYS, &[])
        {
            return false;
        }
        nested_inputs.push(raw_val.clone());
    }

    let mut containers: Vec<&Value> = Vec::with_capacity(1 + nested_inputs.len());
    containers.push(params);
    containers.extend(nested_inputs.iter());

    let Some(effective_cwd) =
        resolve_workspace_declared_cwd(&containers, ws_path, CODEX_READ_ONLY_CWD_KEYS)
    else {
        return false;
    };

    // Enforce thread/turn/environment binding when expected.
    if let Some(val) = map.get("threadId").filter(|v| !v.is_null()) {
        let Some(tid) = val.as_str().filter(|s| !s.trim().is_empty()) else {
            return false;
        };
        if expected_thread_id.is_some_and(|exp| tid != exp) {
            return false;
        }
    } else if expected_thread_id.is_some() {
        return false;
    }
    if let Some(val) = map.get("turnId").filter(|v| !v.is_null()) {
        let Some(tid) = val.as_str().filter(|s| !s.trim().is_empty()) else {
            return false;
        };
        if expected_turn_id.is_some_and(|exp| tid != exp) {
            return false;
        }
    } else if expected_turn_id.is_some() {
        return false;
    }
    if let Some(val) = map.get("startedAtMs").filter(|v| !v.is_null())
        && val.as_u64().is_none()
    {
        return false;
    }
    if let Some(val) = map.get("environmentId").filter(|v| !v.is_null())
        && val.as_str() != Some("local")
    {
        return false;
    }

    let mut found_command = false;
    for container in &containers {
        let Some(c_map) = container.as_object() else {
            continue;
        };
        for key in CODEX_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = c_map.get(*key)
                && !val.is_null()
            {
                if verify_and_extract_workspace_command_value_programs(
                    val,
                    ws_path,
                    Some(&effective_cwd),
                )
                .is_none()
                {
                    return false;
                }
                found_command = true;
            }
        }
    }
    if !found_command {
        return false;
    }

    if let Some(val) = map
        .get("proposedExecpolicyAmendment")
        .filter(|v| !v.is_null())
        && verify_and_extract_workspace_command_value_programs(val, ws_path, Some(&effective_cwd))
            .is_none()
    {
        return false;
    }
    if let Some(val) = map.get("availableDecisions").filter(|v| !v.is_null()) {
        let Some(arr) = val.as_array() else {
            return false;
        };
        let mut has_accept = false;
        for item in arr {
            match item {
                Value::String(s)
                    if matches!(
                        s.as_str(),
                        "accept" | "acceptForSession" | "decline" | "cancel"
                    ) =>
                {
                    if s == "accept" {
                        has_accept = true;
                    }
                }
                Value::Object(obj) if obj.len() == 1 => {
                    let Some(amend_val) = obj
                        .get("acceptWithExecpolicyAmendment")
                        .and_then(Value::as_object)
                        .filter(|m| m.len() == 1)
                        .and_then(|m| m.get("execpolicy_amendment"))
                    else {
                        return false;
                    };
                    if verify_and_extract_workspace_command_value_programs(
                        amend_val,
                        ws_path,
                        Some(&effective_cwd),
                    )
                    .is_none()
                    {
                        return false;
                    }
                }
                _ => return false,
            }
        }
        if !has_accept {
            return false;
        }
    }
    if let Some(val) = map.get("commandActions").filter(|v| !v.is_null()) {
        let Some(arr) = val.as_array() else {
            return false;
        };
        for item in arr {
            if contains_whitespace_padded_key(item) {
                return false;
            }
            let Some(action_map) = item.as_object() else {
                return false;
            };
            if !action_map
                .keys()
                .all(|k| matches!(k.as_str(), "type" | "command" | "path" | "name" | "query"))
            {
                return false;
            }
            if let Some(cmd_val) = action_map.get("command").filter(|v| !v.is_null())
                && verify_and_extract_workspace_command_value_programs(
                    cmd_val,
                    ws_path,
                    Some(&effective_cwd),
                )
                .is_none()
            {
                return false;
            }
            if let Some(path_val) = action_map.get("path").filter(|v| !v.is_null()) {
                let Some(p) = path_val.as_str() else {
                    return false;
                };
                if !is_workspace_confined_path(p, &canon_root, &norm_root, &effective_cwd, false) {
                    return false;
                }
            }
        }
    }

    let Some(extracted_paths) =
        extract_read_only_container_paths(&containers, ws_path, &effective_cwd)
    else {
        return false;
    };
    for (p, p_cwd) in &extracted_paths {
        if !is_workspace_confined_path(p, &canon_root, &norm_root, p_cwd, false)
            || is_path_protected_git_control_target(p, p_cwd)
        {
            return false;
        }
    }
    true
}

fn is_safe_read_only_acp_permission_for_correlation(
    cursor_correlation: &CursorPermissionCorrelation,
    params: &Value,
    tool_kind: &str,
    runtime_kind: RuntimeKind,
    resolved_cwd: &str,
    allow_git_read_only: bool,
) -> bool {
    match cursor_correlation {
        CursorPermissionCorrelation::NotApplicable => {
            is_safe_read_only_acp_permission_request_with_git_policy(
                params,
                tool_kind,
                runtime_kind,
                Some(resolved_cwd),
                allow_git_read_only,
            )
        }
        CursorPermissionCorrelation::MissingOrRejected { .. } => false,
        CursorPermissionCorrelation::Correlated {
            read_only_params: Some(effective_params),
            ..
        } => is_safe_read_only_acp_permission_request_with_git_policy(
            effective_params,
            tool_kind,
            runtime_kind,
            Some(resolved_cwd),
            allow_git_read_only,
        ),
        CursorPermissionCorrelation::Correlated {
            read_only_params: None,
            ..
        } => false,
    }
}

fn acp_permission_looks_like_mcp(params: &Value, tool_kind: &str) -> bool {
    let lower_kind = tool_kind.trim().to_ascii_lowercase();
    if matches!(lower_kind.as_str(), "mcp" | "mcp_tool" | "tool" | "other") {
        return true;
    }
    let mut containers: Vec<Value> = vec![params.clone()];
    for input_key in ["rawInput", "input", "args"] {
        let (objs, _) = normalize_acp_raw_input_objects(params.get(input_key));
        containers.extend(objs);
    }
    if let Some(tc_val) = params.get("toolCall") {
        let mut tool_calls = Vec::new();
        collect_object_values(Some(tc_val), &mut tool_calls);
        for tc in tool_calls {
            containers.push(tc.clone());
            for input_key in ["rawInput", "input", "args"] {
                let (objs, _) = normalize_acp_raw_input_objects(tc.get(input_key));
                containers.extend(objs);
            }
        }
    }

    for container in &containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for (k, v) in map {
            if v.is_null() {
                continue;
            }
            let key_lower = k.trim().to_ascii_lowercase();
            if matches!(
                key_lower.as_str(),
                "servername"
                    | "server"
                    | "mcpserver"
                    | "server_name"
                    | "mcp_server"
                    | "mcptool"
                    | "mcp_tool"
            ) {
                return true;
            }
            if matches!(
                key_lower.as_str(),
                "toolname" | "name" | "tool" | "tool_name"
            ) && v.as_str().is_some_and(tool_name_looks_like_mcp)
            {
                return true;
            }
            if key_lower == "title" && v.as_str().is_some_and(title_looks_like_mcp) {
                return true;
            }
        }
        // Detect Antigravity's `call_mcp_tool` wrapper body (`ToolName` + `Arguments`).
        if map.get("ToolName").is_some_and(|v| !v.is_null())
            && map.get("Arguments").is_some_and(|v| !v.is_null())
        {
            return true;
        }
    }
    false
}

fn redacted_acp_permission_log_fields<'a>(
    params: &'a Value,
    secret_refs: &[&str],
) -> (Vec<&'a str>, String, String) {
    let tool_call = params.get("toolCall").and_then(Value::as_object);
    let mut tool_call_keys: Vec<&'a str> = tool_call
        .map(|obj| obj.keys().map(String::as_str).collect())
        .unwrap_or_default();
    tool_call_keys.sort_unstable();
    let raw_tool_name = tool_call
        .and_then(|tc| {
            ["toolName", "name", "tool"]
                .into_iter()
                .filter_map(|k| tc.get(k).and_then(Value::as_str))
                .map(str::trim)
                .find(|s| !s.is_empty())
        })
        .unwrap_or("");
    let safe_tool_name: String = sanitize_provider_text(raw_tool_name, secret_refs)
        .chars()
        .take(80)
        .collect();
    let raw_title = tool_call
        .and_then(|tc| tc.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let safe_title: String = sanitize_provider_text(raw_title, secret_refs)
        .chars()
        .take(120)
        .collect();
    (tool_call_keys, safe_tool_name, safe_title)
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

fn codex_autonomy_params(
    mode: ChatAutonomyMode,
    has_worktree: bool,
) -> (&'static str, &'static str) {
    match mode {
        ChatAutonomyMode::PlanReadOnly => ("read-only", "untrusted"),
        ChatAutonomyMode::ApprovalRequired => {
            if has_worktree {
                ("workspace-write", "on-request")
            } else {
                ("read-only", "on-request")
            }
        }
        ChatAutonomyMode::AutoEdit => {
            if has_worktree {
                ("workspace-write", "on-request")
            } else {
                ("read-only", "on-request")
            }
        }
        ChatAutonomyMode::AutoApprove => {
            // Match Codex's own OS-enforced `--full-auto` sandbox when a workspace/worktree is
            // bound: workspace reads, edits, and commands execute without prompting while the
            // OS `workspace-write` sandbox denies escapes. Unbound sessions downgrade to
            // `read-only` + `on-request`.
            if has_worktree {
                ("workspace-write", "never")
            } else {
                ("read-only", "on-request")
            }
        }
        // Unrestricted Full Access: Codex executes with `danger-full-access` and `never`
        // (no interactive approval RPCs).
        ChatAutonomyMode::FullAccess => ("danger-full-access", "never"),
    }
}

/// Strictly fail-closed gate for Codex `mcpServer/elicitation/request` server-to-client RPCs.
///
/// Codex (`feature.tool_call_mcp_elicitation = true`) sends an empty-schema form elicitation
/// before executing MCP tool calls under `on-request` / `untrusted` approval policies. Dispatch
/// ONLY auto-accepts empty-schema form elicitations targeting its own attached `"dispatch"` MCP
/// bridge on the active Codex thread (and matching `turnId` once known). Whenever the bridge is
/// room-scoped (`comms_room_scoped == true`) or `effective_autonomy == PlanReadOnly`, Dispatch
/// enforces a valid non-empty `DISPATCH_COMMS_ROOM_ID` plus room-scoped `_meta` tool and `room_id`
/// checks across all autonomy modes.
fn should_accept_codex_mcp_elicitation(
    params: &Value,
    effective_autonomy: ChatAutonomyMode,
    mcp_bridge: Option<&McpBridgeConfig>,
    active_thread_id: &str,
    active_turn_id: Option<&str>,
) -> bool {
    let Some(bridge) = mcp_bridge else {
        return false;
    };

    // Only allow Dispatch's own attached `"dispatch"` MCP server (never third-party or `codex_apps`).
    let Some(server_name) = params.get("serverName").and_then(Value::as_str) else {
        return false;
    };
    if server_name.trim() != "dispatch" {
        return false;
    }

    // If `threadId` is present and non-null, it must be a non-blank string matching the active
    // Codex thread.
    if let Some(tid_val) = params.get("threadId")
        && !tid_val.is_null()
    {
        let Some(tid_str) = tid_val.as_str() else {
            return false;
        };
        let trimmed_tid = tid_str.trim();
        if trimmed_tid.is_empty() || trimmed_tid != active_thread_id {
            return false;
        }
    }

    // If `turnId` is present and non-null, it must be a non-blank string and match `active_turn_id`
    // once known.
    if let Some(turn_val) = params.get("turnId")
        && !turn_val.is_null()
    {
        let Some(turn_str) = turn_val.as_str() else {
            return false;
        };
        let trimmed_turn = turn_str.trim();
        if trimmed_turn.is_empty() {
            return false;
        }
        if let Some(expected_turn_id) = active_turn_id
            && trimmed_turn != expected_turn_id
        {
            return false;
        }
    }

    // Only accept form-mode MCP tool-call approvals; never auto-accept `"url"` OAuth/browser
    // elicitations or unknown modes.
    let Some(mode) = params.get("mode").and_then(Value::as_str).map(str::trim) else {
        return false;
    };
    if !matches!(mode, "form" | "openai/form" | "openaiForm") {
        return false;
    }
    if params.get("url").is_some_and(|v| !v.is_null()) {
        return false;
    }

    // Never auto-accept interactive forms requesting user-supplied fields; `dispatch-mcp` never
    // asks for form input and Codex tool-call approvals use an empty schema.
    if let Some(schema) = params.get("requestedSchema")
        && !schema.is_null()
    {
        let Some(schema_obj) = schema.as_object() else {
            return false;
        };
        if let Some(props) = schema_obj.get("properties")
            && !props.is_null()
        {
            let Some(props_obj) = props.as_object() else {
                return false;
            };
            if !props_obj.is_empty() {
                return false;
            }
        }
        if let Some(required) = schema_obj.get("required")
            && !required.is_null()
        {
            let Some(required_arr) = required.as_array() else {
                return false;
            };
            if !required_arr.is_empty() {
                return false;
            }
        }
    }

    // Validate optional `_meta`: if `codex_approval_kind` is present, it must be `"mcp_tool_call"`.
    let meta_obj = match params.get("_meta") {
        None | Some(Value::Null) => None,
        Some(Value::Object(obj)) => Some(obj),
        Some(_) => return false,
    };
    if let Some(meta) = meta_obj
        && let Some(kind_val) = meta.get("codex_approval_kind")
        && !kind_val.is_null()
        && kind_val.as_str().map(str::trim) != Some("mcp_tool_call")
    {
        return false;
    }

    if bridge.comms_room_scoped || effective_autonomy == ChatAutonomyMode::PlanReadOnly {
        let Some(expected_room_id) = comms_room_scoped_bridge_room_id(bridge) else {
            return false;
        };
        if let Some(meta) = meta_obj {
            for key in ["tool_name", "toolName", "name", "tool"] {
                if let Some(val) = meta.get(key)
                    && !val.is_null()
                {
                    let tool_str = val.as_str().or_else(|| {
                        val.as_object()
                            .and_then(|obj| {
                                obj.get("name")
                                    .or_else(|| obj.get("tool_name"))
                                    .or_else(|| obj.get("toolName"))
                            })
                            .and_then(Value::as_str)
                    });
                    let Some(raw_tool) = tool_str else {
                        return false;
                    };
                    if parse_verified_comms_room_mcp_tool_name(raw_tool).is_none() {
                        return false;
                    }
                }
            }
            for args_key in ["tool_params", "toolParams", "arguments", "input"] {
                if let Some(args_val) = meta.get(args_key)
                    && !args_val.is_null()
                {
                    let parsed_owned: Option<serde_json::Map<String, Value>> = match args_val {
                        Value::Object(_) => None,
                        Value::String(raw) => match serde_json::from_str::<Value>(raw) {
                            Ok(Value::Object(obj)) => Some(obj),
                            _ => return false,
                        },
                        _ => return false,
                    };
                    let args_obj = match (args_val, parsed_owned.as_ref()) {
                        (Value::Object(obj), _) => obj,
                        (_, Some(obj)) => obj,
                        _ => return false,
                    };
                    for rid_key in ["room_id", "roomId"] {
                        if let Some(rid_val) = args_obj.get(rid_key)
                            && !rid_val.is_null()
                        {
                            let Some(rid) = rid_val.as_str().map(str::trim) else {
                                return false;
                            };
                            if rid != expected_room_id {
                                return false;
                            }
                        }
                    }
                }
            }
        }
    }
    true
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

fn is_subagent_descriptor(kind: Option<&str>, name: Option<&str>, title: Option<&str>) -> bool {
    let matches_token = |raw: &str| {
        let lower = raw.trim().to_ascii_lowercase();
        matches!(
            lower.as_str(),
            "collabagenttoolcall"
                | "collab_agent_tool_call"
                | "subagent"
                | "sub_agent"
                | "sub-agent"
                | "agent"
                | "invoke_subagent"
                | "spawn_agent"
                | "delegate_task"
        )
    };
    kind.is_some_and(matches_token)
        || name.is_some_and(matches_token)
        || title.is_some_and(matches_token)
}

fn first_non_empty_str(obj: &Value, keys: &[&str]) -> Option<String> {
    keys.iter()
        .filter_map(|key| obj.get(*key).and_then(Value::as_str))
        .map(str::trim)
        .find(|s| !s.is_empty())
        .map(str::to_string)
}

fn extract_explicit_subagent_role(obj: &Value) -> Option<String> {
    first_non_empty_str(
        obj,
        &[
            "role",
            "agentRole",
            "agent_role",
            "receiverRole",
            "receiver_role",
            "subagentRole",
        ],
    )
}

fn extract_subagent_role(obj: &Value, fallback: &str) -> String {
    extract_explicit_subagent_role(obj)
        .or_else(|| first_non_empty_str(obj, &["title", "name"]))
        .unwrap_or_else(|| fallback.to_string())
}

fn extract_codex_tool_name(item: &Value) -> String {
    let item_type = item.get("type").and_then(Value::as_str).map(str::trim);
    if item_type.is_some_and(|t| {
        t.eq_ignore_ascii_case("mcpToolCall") || t.eq_ignore_ascii_case("mcp_tool_call")
    }) && let Some(tool) = first_non_empty_str(item, &["tool", "toolName", "tool_name", "name"])
    {
        let server = first_non_empty_str(
            item,
            &[
                "server",
                "serverName",
                "server_name",
                "mcpServer",
                "mcp_server",
            ],
        );
        return format_mcp_tool_name(server.as_deref(), &tool);
    }
    first_non_empty_str(item, &["name", "type"]).unwrap_or_else(|| "tool".to_string())
}

fn extract_codex_failure_summary(
    item: &Value,
    params: &Value,
    explicit_error: Option<String>,
    result_is_error: bool,
    secrets: &[&str],
) -> Option<String> {
    let raw = explicit_error
        .or_else(|| {
            result_is_error
                .then(|| item.get("result").and_then(extract_tool_error_text))
                .flatten()
        })
        .or_else(|| {
            first_non_empty_str(
                item,
                &[
                    "reason",
                    "message",
                    "stderr",
                    "aggregatedOutput",
                    "aggregated_output",
                    "summary",
                    "output",
                ],
            )
        })
        .or_else(|| item.get("result").and_then(extract_tool_error_text))
        .or_else(|| first_non_empty_str(params, &["reason", "message"]))?;
    sanitize_failure_summary_uncapped(&raw, secrets)
}

fn extract_codex_token_usage(params: &Value) -> Option<(u64, Option<u64>)> {
    let usage_obj = params
        .get("tokenUsage")
        .or_else(|| params.get("token_usage"))
        .unwrap_or(params);
    let used_tokens = usage_obj
        .get("last")
        .and_then(|l| l.get("totalTokens").or_else(|| l.get("total_tokens")))
        .or_else(|| {
            usage_obj
                .get("total")
                .and_then(|t| t.get("totalTokens").or_else(|| t.get("total_tokens")))
        })
        .or_else(|| usage_obj.get("usedTokens"))
        .or_else(|| usage_obj.get("used_tokens"))
        .or_else(|| usage_obj.get("totalTokens"))
        .or_else(|| usage_obj.get("total_tokens"))
        .and_then(Value::as_u64)
        .or_else(|| {
            let input = usage_obj
                .get("inputTokens")
                .or_else(|| usage_obj.get("input_tokens"))
                .and_then(Value::as_u64)?;
            let output = usage_obj
                .get("outputTokens")
                .or_else(|| usage_obj.get("output_tokens"))
                .and_then(Value::as_u64)
                .unwrap_or(0);
            Some(input.saturating_add(output))
        })?;
    let max_tokens = usage_obj
        .get("modelContextWindow")
        .or_else(|| usage_obj.get("model_context_window"))
        .or_else(|| params.get("modelContextWindow"))
        .or_else(|| params.get("model_context_window"))
        .or_else(|| usage_obj.get("maxContextTokens"))
        .or_else(|| usage_obj.get("max_tokens"))
        .or_else(|| usage_obj.get("contextWindow"))
        .and_then(Value::as_u64)
        .filter(|v| *v > 0);
    Some((used_tokens, max_tokens))
}

/// Normalizes a Codex `app-server` v2 JSON-RPC notification into a [`ChatTurnEvent`].
pub fn normalize_codex_notification(method: &str, params: &Value) -> Option<ChatTurnEvent> {
    normalize_codex_notification_with_secrets(method, params, &[])
}

fn normalize_codex_notification_with_secrets(
    method: &str,
    params: &Value,
    secrets: &[&str],
) -> Option<ChatTurnEvent> {
    match method {
        "item/agentMessage/delta" | "turn/delta" => {
            let delta = params
                .get("delta")
                .or_else(|| params.get("text"))
                .and_then(Value::as_str)?;
            Some(ChatTurnEvent::DeltaText {
                delta: delta.to_string(),
            })
        }
        "item/started" => {
            let item = params.get("item")?;
            let call_id = item
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("tool_call")
                .to_string();
            let tool_name = extract_codex_tool_name(item);
            let summary = item
                .get("summary")
                .or_else(|| item.get("command"))
                .or_else(|| item.get("prompt"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            if is_subagent_descriptor(
                item.get("type").and_then(Value::as_str),
                item.get("name").and_then(Value::as_str),
                None,
            ) {
                return Some(ChatTurnEvent::SubAgentUpdated {
                    sub_agent_id: call_id,
                    role: extract_subagent_role(item, "Sub-agent"),
                    status: "running".to_string(),
                    summary,
                });
            }
            Some(ChatTurnEvent::ToolCallStarted {
                call_id,
                tool_name,
                summary,
            })
        }
        "item/completed" => {
            let item = params.get("item")?;
            let call_id = item
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("tool_call")
                .to_string();
            let tool_name = extract_codex_tool_name(item);
            let status_failed = item
                .get("status")
                .and_then(Value::as_str)
                .is_some_and(is_failed_tool_status);
            let explicit_error = item
                .get("error")
                .and_then(extract_tool_error_text)
                .or_else(|| params.get("error").and_then(extract_tool_error_text));
            let result_is_error = item
                .get("result")
                .and_then(|r| r.get("isError").or_else(|| r.get("is_error")))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let succeeded = !status_failed && explicit_error.is_none() && !result_is_error;
            let summary = if succeeded {
                item.get("summary")
                    .or_else(|| item.get("output"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            } else {
                extract_codex_failure_summary(
                    item,
                    params,
                    explicit_error,
                    result_is_error,
                    secrets,
                )
            };
            if is_subagent_descriptor(
                item.get("type").and_then(Value::as_str),
                item.get("name").and_then(Value::as_str),
                None,
            ) {
                return Some(ChatTurnEvent::SubAgentUpdated {
                    sub_agent_id: call_id,
                    role: extract_subagent_role(item, "Sub-agent"),
                    status: if succeeded { "completed" } else { "failed" }.to_string(),
                    summary,
                });
            }
            Some(ChatTurnEvent::ToolCallCompleted {
                call_id,
                tool_name,
                succeeded,
                summary,
            })
        }
        "thread/tokenUsage/updated" => {
            let (used_tokens, explicit_max_tokens) = extract_codex_token_usage(params)?;
            let max_tokens = explicit_max_tokens.unwrap_or(200_000);
            Some(ChatTurnEvent::ContextUsageUpdated {
                used_tokens,
                max_tokens,
            })
        }
        "turn/completed" => {
            let status = params
                .get("turn")
                .and_then(|t| t.get("status"))
                .or_else(|| params.get("status"))
                .and_then(Value::as_str)
                .unwrap_or("completed");
            if matches!(status, "interrupted" | "cancelled") {
                return Some(ChatTurnEvent::TurnInterrupted {
                    partial_text: params
                        .get("partialText")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                    reason: "turn interrupted".to_string(),
                });
            }
            if status == "failed" {
                return Some(ChatTurnEvent::TurnFailed {
                    error: params
                        .get("error")
                        .and_then(Value::as_str)
                        .unwrap_or("codex turn failed")
                        .to_string(),
                    retryable: true,
                });
            }
            let final_text = params
                .get("finalText")
                .or_else(|| params.get("text"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let model = params
                .get("model")
                .and_then(Value::as_str)
                .map(str::to_string);
            Some(ChatTurnEvent::TurnCompleted { final_text, model })
        }
        "turn/interrupted" => Some(ChatTurnEvent::TurnInterrupted {
            partial_text: params
                .get("partialText")
                .and_then(Value::as_str)
                .map(str::to_string),
            reason: params
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("interrupted")
                .to_string(),
        }),
        "turn/failed" => Some(ChatTurnEvent::TurnFailed {
            error: params
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("codex turn failed")
                .to_string(),
            retryable: params
                .get("retryable")
                .and_then(Value::as_bool)
                .unwrap_or(true),
        }),
        _ => None,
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
