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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dispatch_core::{
    ActionType, AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnEventKind, ChatTurnId,
    DecisionCardId, OrgId, RuntimeKind,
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
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use utoipa::ToSchema;

use crate::storage::Redactor;
use crate::writing::config::{AcpHarnessConfig, DEFAULT_ACP_ARGS, DEFAULT_ACP_BINARY};

use super::antigravity_transport::classify_kill_output;
use super::codex::CodexAdapterConfig;
use super::cursor_cloud::{CursorCloudAdapterConfig, normalize_cursor_repository};
use super::types::{McpBridgeConfig, RuntimeSecret};
use super::{
    DEFAULT_MAX_RESPONSE_BYTES, build_secure_http_client, build_session_url,
    read_bounded_http_body, read_redacted_error_snippet, redact_secrets,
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

/// Live pending approval waiter returned by [`ChatApprovalBridge::request_approval`].
///
/// Carries an RAII drop hook so turn cancellation, timeouts, or panics always unregister the
/// pending waiter cleanly without leaking entries.
pub struct PendingChatApproval {
    decision_card_id: DecisionCardId,
    receiver: oneshot::Receiver<ChatApprovalDecision>,
    on_drop: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl fmt::Debug for PendingChatApproval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingChatApproval")
            .field("decision_card_id", &self.decision_card_id)
            .finish()
    }
}

impl PendingChatApproval {
    /// Creates a new [`PendingChatApproval`] with an RAII cleanup hook invoked on drop.
    pub fn new(
        decision_card_id: DecisionCardId,
        receiver: oneshot::Receiver<ChatApprovalDecision>,
        on_drop: impl FnOnce() + Send + Sync + 'static,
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
}

impl Drop for PendingChatApproval {
    fn drop(&mut self) {
        if let Some(cleanup) = self.on_drop.take() {
            cleanup();
        }
    }
}

/// Async bridge allowing live [`HarnessProvider`] turns to pause mid-turn on a Decision Inbox
/// approval card and resume once the owner resolves it.
#[async_trait]
pub trait ChatApprovalBridge: Send + Sync {
    /// Persists a Decision Inbox card, registers the waiter, and publishes `ApprovalRequested`
    /// (or publishes a non-terminal declined `ApprovalResolved` and returns `None` when required
    /// product/policy context is missing or the action requires exact-plan approval).
    async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval>;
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
    /// Optional bounded timeout per mid-turn approval pause (clamped to remaining turn deadline).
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
}

/// Registry mapping [`RuntimeKind`] variants to concrete [`HarnessProvider`] instances.
#[derive(Clone, Default)]
pub struct HarnessProviderRegistry {
    providers: BTreeMap<RuntimeKind, Arc<dyn HarnessProvider>>,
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

        if let Some(api_key) = non_empty_env(env, "DISPATCH_CURSOR_CLOUD_API_KEY") {
            let base = non_empty_env(env, "DISPATCH_CURSOR_CLOUD_API_URL")
                .unwrap_or(super::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL);
            let cfg = CursorCloudAdapterConfig::new(base, RuntimeSecret::new(api_key));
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
                Some(raw) => raw
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .collect(),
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
                ..AcpHarnessConfig::default()
            };
            let mut provider = AntigravityChatProvider::new(cfg);
            if let Some(bin) = non_empty_env(env, "DISPATCH_MCP_BIN") {
                provider = provider.with_mcp_bin(bin);
            }
            reg.register(Arc::new(provider));
        }

        reg
    }

    /// Builds a registry from the current process environment.
    pub fn from_env() -> Self {
        let map: HashMap<String, String> = std::env::vars().collect();
        Self::from_env_map(&map)
    }

    /// Registers (or replaces) a [`HarnessProvider`] for its declared [`RuntimeKind`].
    pub fn register(&mut self, provider: Arc<dyn HarnessProvider>) -> &mut Self {
        self.providers.insert(provider.runtime_kind(), provider);
        self
    }

    /// Looks up the registered provider for `kind`.
    pub fn get(&self, kind: RuntimeKind) -> Option<Arc<dyn HarnessProvider>> {
        self.providers.get(&kind).cloned()
    }

    /// Returns descriptors for all registered providers in deterministic [`RuntimeKind`] order.
    pub fn list_descriptors(&self) -> Vec<HarnessProviderDescriptor> {
        self.providers.values().map(|p| p.descriptor()).collect()
    }
}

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

/// Returns `true` when an [`ActionType`] is high-impact or targets a deployment/infrastructure
/// environment and therefore MUST always require owner approval even under `AutoEdit`.
const fn is_privileged_or_deploy_action(action: ActionType) -> bool {
    action.is_privileged() || action.requires_environment()
}

/// Classifies a provider approval request (from method name, tool kind, and summary/command text)
/// into a canonical [`ActionType`] while failing safe on privileged/deploy/infrastructure keywords.
fn classify_approval_action(method_or_kind: &str, summary: &str) -> ActionType {
    let combined = format!("{method_or_kind} {summary}").to_ascii_lowercase();
    if combined.contains("terraform")
        || combined.contains("pulumi")
        || combined.contains("ansible")
        || combined.contains("cloudformation")
        || combined.contains("kubectl")
        || combined.contains("helm ")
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
    {
        return ActionType::PushCode;
    }
    if lower_kind == "read" || lower_kind == "search" {
        return ActionType::ReadRepo;
    }
    ActionType::RunTests
}

/// Returns `true` when `action` may be auto-approved under [`ChatAutonomyMode::AutoEdit`].
const fn should_auto_approve_in_auto_edit(action: ActionType, has_working_dir: bool) -> bool {
    !is_privileged_or_deploy_action(action)
        && (has_working_dir || matches!(action, ActionType::ReadRepo))
}

fn fingerprint_mcp_bridge(bridge: Option<&McpBridgeConfig>) -> Option<[u8; 32]> {
    let bridge = bridge?;
    let mut hasher = Sha256::new();
    hasher.update(bridge.endpoint_url.as_bytes());
    hasher.update([0]);
    hasher.update(bridge.worker_token.expose().as_bytes());
    for (k, v) in &bridge.extra_env {
        hasher.update([0]);
        hasher.update(k.as_bytes());
        hasher.update(b"=");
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
type ActiveWatchCancels = Arc<StdMutex<HashMap<ActiveTurnKey, watch::Sender<bool>>>>;
type ActiveReasonCancels = Arc<StdMutex<HashMap<ActiveTurnKey, watch::Sender<Option<String>>>>>;
type ActiveMockControls = Arc<StdMutex<HashMap<ActiveTurnKey, mpsc::UnboundedSender<MockControl>>>>;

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
const ACP_CHAT_FORBIDDEN_EXTRA_ENV_PREFIXES: &[&str] = &["XDG_", "LD_", "DYLD_"];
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

#[cfg(unix)]
fn signal_acp_process_group(pgid: u32, signal: &'static str) -> Option<bool> {
    if pgid == 0 {
        return None;
    }
    let script = match signal {
        "0" => "kill -0 \"-$1\"",
        "TERM" => "kill -TERM \"-$1\"",
        "KILL" => "kill -KILL \"-$1\"",
        _ => return None,
    };
    let output = Command::new("/bin/sh")
        .args(["-c", script, "_", &pgid.to_string()])
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .ok()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    classify_kill_output(output.status.code(), &stderr)
}

#[cfg(not(unix))]
fn signal_acp_process_group(_pgid: u32, _signal: &'static str) -> Option<bool> {
    None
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
    /// Sends a single JSON-RPC 2.0 frame to the ACP agent.
    async fn send_frame(&mut self, frame: Value) -> Result<(), ChatProviderError>;

    /// Receives the next JSON-RPC 2.0 frame from the ACP agent, or `None` on stdout EOF.
    async fn recv_frame(&mut self) -> Result<Option<Value>, ChatProviderError>;

    /// Returns `true` when the underlying child process/transport is still alive and healthy.
    fn is_alive(&self) -> bool;

    /// Idempotently shuts down and reaps the underlying process group (also guaranteed on Drop).
    async fn terminate(&mut self);
}

/// Pluggable transport factory spawning persistent [`AcpChatConnection`] instances for
/// [`AntigravityChatProvider`].
#[async_trait]
pub trait AcpChatTransport: Send + Sync {
    /// Spawns a new ACP v1 stdio connection rooted at `working_directory` (or a fresh ephemeral
    /// `0700` directory when `working_directory` is `None`), returning `(connection, resolved_cwd)`.
    async fn connect(
        &self,
        working_directory: Option<&Path>,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError>;
}

struct StdAcpProcessGuard {
    pgid: u32,
    child: StdMutex<Child>,
    stdin_tx: StdMutex<Option<std::sync::mpsc::SyncSender<String>>>,
    torn_down: AtomicBool,
    _sandbox: AcpChatSandboxDir,
}

impl StdAcpProcessGuard {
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

impl Drop for StdAcpProcessGuard {
    fn drop(&mut self) {
        self.teardown_blocking();
    }
}

struct StdAcpChatConnection {
    guard: Arc<StdAcpProcessGuard>,
    stdout_rx: mpsc::Receiver<Value>,
    stderr_tail: Arc<StdMutex<Vec<u8>>>,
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
        let tx = self
            .guard
            .stdin_tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| ChatProviderError::Unavailable {
                reason: "antigravity ACP stdin is closed".to_string(),
                retryable: true,
            })?;
        let serialized = frame.to_string();
        tokio::task::spawn_blocking(move || tx.send(serialized))
            .await
            .map_err(|_| ChatProviderError::Unavailable {
                reason: "antigravity ACP stdin send task panicked".to_string(),
                retryable: true,
            })?
            .map_err(|_| ChatProviderError::Unavailable {
                reason: "antigravity ACP stdin writer disconnected".to_string(),
                retryable: true,
            })
    }

    async fn recv_frame(&mut self) -> Result<Option<Value>, ChatProviderError> {
        match self.stdout_rx.recv().await {
            Some(val) => Ok(Some(val)),
            None => {
                let snippet = self.stderr_snippet();
                if !snippet.is_empty() && !self.guard.is_alive() {
                    tracing::debug!(stderr = %snippet, "antigravity ACP stdout closed with stderr");
                }
                Ok(None)
            }
        }
    }

    fn is_alive(&self) -> bool {
        self.guard.is_alive()
    }

    async fn terminate(&mut self) {
        let guard = Arc::clone(&self.guard);
        let _ = tokio::task::spawn_blocking(move || guard.teardown_blocking()).await;
    }
}

/// Production [`AcpChatTransport`] spawning the user's official `agy acp --stdio` binary in an
/// isolated process group with strict environment hygiene and RAII cleanup.
#[derive(Debug, Clone)]
pub struct StdAcpChatTransport {
    config: AcpHarnessConfig,
}

impl StdAcpChatTransport {
    pub fn new(config: AcpHarnessConfig) -> Self {
        Self { config }
    }
}

#[async_trait]
impl AcpChatTransport for StdAcpChatTransport {
    async fn connect(
        &self,
        working_directory: Option<&Path>,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
        let config = self.config.clone();
        let explicit_wd = working_directory.map(Path::to_path_buf);

        tokio::task::spawn_blocking(
            move || -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
                let sandbox = AcpChatSandboxDir::create()?;
                let cwd_path = match explicit_wd
                    .as_deref()
                    .or(config.working_directory.as_deref())
                {
                    Some(explicit) => resolve_acp_abs_path(explicit)?,
                    None => sandbox.work.clone(),
                };

                let mut cmd = Command::new(&config.binary);
                cmd.args(&config.args)
                    .env_clear()
                    .current_dir(&cwd_path)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped());

                for allowed in ACP_CHAT_SAFE_INHERITED_ENV {
                    if let Some(val) = std::env::var_os(allowed) {
                        cmd.env(allowed, val);
                    }
                }
                if config.inherit_user_home {
                    for allowed in ACP_CHAT_OPT_IN_USER_HOME_ENV {
                        if let Some(val) = std::env::var_os(allowed) {
                            cmd.env(allowed, val);
                        }
                    }
                    cmd.env("TMPDIR", &sandbox.tmp);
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

                #[cfg(unix)]
                {
                    use std::os::unix::process::CommandExt as _;
                    cmd.process_group(0);
                }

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

                let pgid = child.id();
                let stdin = child
                    .stdin
                    .take()
                    .ok_or_else(|| ChatProviderError::Unavailable {
                        reason: "ACP subprocess stdin pipe unavailable".to_string(),
                        retryable: true,
                    })?;
                let stdout = child
                    .stdout
                    .take()
                    .ok_or_else(|| ChatProviderError::Unavailable {
                        reason: "ACP subprocess stdout pipe unavailable".to_string(),
                        retryable: true,
                    })?;
                let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
                if let Some(mut stderr) = child.stderr.take() {
                    let tail = Arc::clone(&stderr_tail);
                    let _ = std::thread::Builder::new()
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
                        });
                }

                let (stdin_tx, stdin_rx) =
                    std::sync::mpsc::sync_channel::<String>(ACP_CHAT_STDIN_QUEUE_CAP);
                let _ = std::thread::Builder::new()
                    .name("dispatch-acp-chat-stdin".to_string())
                    .spawn(move || {
                        let mut stdin = stdin;
                        while let Ok(line) = stdin_rx.recv() {
                            if writeln!(stdin, "{line}").is_err() || stdin.flush().is_err() {
                                break;
                            }
                        }
                    });

                let (stdout_tx, stdout_rx) = mpsc::channel::<Value>(ACP_CHAT_STDOUT_CHANNEL_CAP);
                let _ = std::thread::Builder::new()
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
                    });

                let guard = Arc::new(StdAcpProcessGuard {
                    pgid,
                    child: StdMutex::new(child),
                    stdin_tx: StdMutex::new(Some(stdin_tx)),
                    torn_down: AtomicBool::new(false),
                    _sandbox: sandbox,
                });
                let conn = StdAcpChatConnection {
                    guard,
                    stdout_rx,
                    stderr_tail,
                };
                Ok((Box::new(conn), cwd_path))
            },
        )
        .await
        .map_err(|_| ChatProviderError::Unavailable {
            reason: "antigravity ACP connect task panicked".to_string(),
            retryable: true,
        })?
    }
}

struct LiveAcpSession {
    conn: Box<dyn AcpChatConnection>,
    acp_session_id: String,
    handle_cwd: Option<String>,
    has_mcp: bool,
    autonomy: ChatAutonomyMode,
    mcp_fingerprint: Option<[u8; 32]>,
    next_rpc_id: u64,
}

type LiveAcpSessionPool = Arc<StdMutex<HashMap<(OrgId, ChatSessionId), LiveAcpSession>>>;

fn build_acp_chat_client_capabilities(mode: ChatAutonomyMode, has_worktree: bool) -> Value {
    match mode {
        ChatAutonomyMode::PlanReadOnly => json!({
            "fs": {
                "readTextFile": false,
                "writeTextFile": false,
            },
            "terminal": false,
        }),
        ChatAutonomyMode::ApprovalRequired | ChatAutonomyMode::AutoEdit => {
            if has_worktree {
                json!({
                    "fs": {
                        "readTextFile": true,
                        "writeTextFile": true,
                    },
                    "terminal": true,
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
    }
}

fn build_acp_chat_mcp_servers(mcp_bin: &str, bridge: Option<&McpBridgeConfig>) -> Value {
    let Some(bridge) = bridge else {
        return json!([]);
    };
    let mut env_entries: Vec<Value> = Vec::new();
    for (k, v) in &bridge.extra_env {
        if !k.eq_ignore_ascii_case("DISPATCH_MCP_BIN")
            && !k.eq_ignore_ascii_case("DISPATCH_MCP_URL")
            && !k.eq_ignore_ascii_case("DISPATCH_SERVER_URL")
            && !k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN")
            && !k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN_FILE")
        {
            env_entries.push(json!({ "name": k, "value": v }));
        }
    }
    env_entries.push(json!({
        "name": "DISPATCH_SERVER_URL",
        "value": bridge.endpoint_url,
    }));
    env_entries.push(json!({
        "name": "DISPATCH_WORKER_TOKEN",
        "value": bridge.worker_token.expose(),
    }));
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

fn build_acp_chat_permission_response(id: &Value, params: &Value, allow: bool) -> Value {
    let preferred_kinds: &[&str] = if allow {
        &["allow_once", "allow_always"]
    } else {
        &["reject_once", "reject_always"]
    };
    let selected_id = params
        .get("options")
        .and_then(Value::as_array)
        .and_then(|opts| {
            preferred_kinds.iter().find_map(|wanted| {
                opts.iter().find_map(|opt| {
                    let kind = opt.get("kind").and_then(Value::as_str)?;
                    if kind == *wanted {
                        opt.get("optionId")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    } else {
                        None
                    }
                })
            })
        });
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

/// Normalizes an ACP v1 `session/update` JSON-RPC notification into a [`ChatTurnEvent`].
pub fn normalize_acp_notification(method: &str, params: &Value) -> Option<ChatTurnEvent> {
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
            let tool_name = update
                .get("title")
                .or_else(|| update.get("name"))
                .or_else(|| update.get("kind"))
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .to_string();
            let summary = update
                .get("summary")
                .or_else(|| update.get("title"))
                .and_then(Value::as_str)
                .map(str::to_string);
            let status = update.get("status").and_then(Value::as_str);
            if matches!(
                status,
                Some("completed" | "succeeded" | "failed" | "error" | "cancelled")
            ) {
                Some(ChatTurnEvent::ToolCallCompleted {
                    call_id,
                    tool_name,
                    succeeded: !matches!(status, Some("failed" | "error" | "cancelled")),
                    summary,
                })
            } else {
                Some(ChatTurnEvent::ToolCallStarted {
                    call_id,
                    tool_name,
                    summary,
                })
            }
        }
        "tool_call_update" => {
            let status = update.get("status").and_then(Value::as_str)?;
            if !matches!(
                status,
                "completed" | "succeeded" | "failed" | "error" | "cancelled"
            ) {
                return None;
            }
            let call_id = update
                .get("toolCallId")
                .or_else(|| update.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("tool_call")
                .to_string();
            let tool_name = update
                .get("title")
                .or_else(|| update.get("name"))
                .or_else(|| update.get("kind"))
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .to_string();
            let summary = update
                .get("summary")
                .or_else(|| update.get("title"))
                .and_then(Value::as_str)
                .map(str::to_string)
                .or_else(|| update.get("content").and_then(extract_acp_content_text));
            Some(ChatTurnEvent::ToolCallCompleted {
                call_id,
                tool_name,
                succeeded: !matches!(status, "failed" | "error" | "cancelled"),
                summary,
            })
        }
        _ => None,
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

async fn read_acp_handshake_response(
    conn: &mut dyn AcpChatConnection,
    expected_id: u64,
    operation: &'static str,
    deadline: tokio::time::Instant,
    cancel_rx: &mut watch::Receiver<Option<String>>,
    secrets: &[&str],
    allow_handle_expired: bool,
) -> Result<Value, ChatProviderError> {
    loop {
        let pending_cancel = cancel_rx.borrow().clone();
        if let Some(reason) = pending_cancel {
            return Err(ChatProviderError::Interrupted {
                partial_text: None,
                reason,
            });
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(ChatProviderError::Unavailable {
                reason: format!("antigravity ACP `{operation}` timed out"),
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
                    reason,
                });
            }
            res = timeout(remaining, conn.recv_frame()) => match res {
                Err(_) => {
                    return Err(ChatProviderError::Unavailable {
                        reason: format!("antigravity ACP `{operation}` timed out"),
                        retryable: true,
                    });
                }
                Ok(inner) => inner?,
            }
        };

        let Some(val) = next_frame else {
            return Err(ChatProviderError::Unavailable {
                reason: format!("antigravity ACP stdout closed before `{operation}` completed"),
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

        // Ignore notifications (e.g. replayed history `session/update` during `session/load`).
        if val.get("method").is_some() {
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
            if allow_handle_expired && is_acp_session_expired_error(code, &clean_msg) {
                return Err(ChatProviderError::HandleExpired { reason: clean_msg });
            }
            return Err(ChatProviderError::Unavailable {
                reason: format!("antigravity ACP `{operation}` error: {clean_msg}"),
                retryable: true,
            });
        }

        return Ok(val.get("result").cloned().unwrap_or_else(|| json!({})));
    }
}

fn classify_acp_permission_request(params: &Value, secrets: &[&str]) -> (ActionType, String) {
    let tool_call = params.get("toolCall");
    let tool_kind = tool_call
        .and_then(|tc| tc.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let title = tool_call
        .and_then(|tc| tc.get("title"))
        .and_then(Value::as_str);
    let raw_input_hint = tool_call
        .and_then(|tc| tc.get("rawInput"))
        .map(|v| match v.as_str() {
            Some(s) => s.to_string(),
            None => v.to_string(),
        });
    let raw_summary = title
        .or_else(|| params.get("reason").and_then(Value::as_str))
        .or_else(|| params.get("command").and_then(Value::as_str))
        .or_else(|| params.get("summary").and_then(Value::as_str))
        .map(str::to_string)
        .unwrap_or_else(|| "Antigravity ACP requested tool permission".to_string());
    let classify_text = match raw_input_hint {
        Some(ref hint) => format!("{raw_summary} {hint}"),
        None => raw_summary.clone(),
    };
    let action = classify_approval_action(tool_kind, &classify_text);
    let safe_summary = sanitize_provider_text(&raw_summary, secrets);
    (action, safe_summary)
}

/// First-class persistent streaming Antigravity ACP v1 stdio chat harness provider (`agy acp --stdio`).
pub struct AntigravityChatProvider {
    config: Option<AcpHarnessConfig>,
    transport: Option<Arc<dyn AcpChatTransport>>,
    mcp_bin: String,
    models: Vec<String>,
    active_cancels: ActiveReasonCancels,
    live_sessions: LiveAcpSessionPool,
}

impl fmt::Debug for AntigravityChatProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AntigravityChatProvider")
            .field("configured", &self.transport.is_some())
            .field("mcp_bin", &self.mcp_bin)
            .field("models", &self.models)
            .finish()
    }
}

impl AntigravityChatProvider {
    pub fn unconfigured() -> Self {
        Self {
            config: None,
            transport: None,
            mcp_bin: "dispatch-mcp".to_string(),
            models: vec!["gemini-2.5-pro".to_string(), "gemini-2.5-flash".to_string()],
            active_cancels: Arc::new(StdMutex::new(HashMap::new())),
            live_sessions: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    pub fn new(config: AcpHarnessConfig) -> Self {
        let transport: Arc<dyn AcpChatTransport> =
            Arc::new(StdAcpChatTransport::new(config.clone()));
        Self {
            config: Some(config),
            transport: Some(transport),
            mcp_bin: "dispatch-mcp".to_string(),
            models: vec!["gemini-2.5-pro".to_string(), "gemini-2.5-flash".to_string()],
            active_cancels: Arc::new(StdMutex::new(HashMap::new())),
            live_sessions: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    /// Constructs a configured [`AntigravityChatProvider`] backed by a custom [`AcpChatTransport`]
    /// (for deterministic in-process mock testing without spawning an external `agy` binary).
    pub fn with_transport(config: AcpHarnessConfig, transport: Arc<dyn AcpChatTransport>) -> Self {
        Self {
            config: Some(config),
            transport: Some(transport),
            mcp_bin: "dispatch-mcp".to_string(),
            models: vec!["gemini-2.5-pro".to_string(), "gemini-2.5-flash".to_string()],
            active_cancels: Arc::new(StdMutex::new(HashMap::new())),
            live_sessions: Arc::new(StdMutex::new(HashMap::new())),
        }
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

    /// Honest capabilities reflecting persistent streaming ACP v1 stdio execution.
    pub const CAPABILITIES: HarnessCapabilities = HarnessCapabilities {
        supports_streaming: true,
        supports_session_resume: true,
        supports_mcp: true,
        supports_steer: false,
        supports_interrupt: true,
        supports_worktree_edits: true,
    };
}

#[async_trait]
impl HarnessProvider for AntigravityChatProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        RuntimeKind::Antigravity
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: RuntimeKind::Antigravity,
            provider_id: "antigravity-acp".to_string(),
            display_name: "Antigravity ACP".to_string(),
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
            key: turn_key,
        };

        let effective_handle_cwd = if req.effective_autonomy == ChatAutonomyMode::PlanReadOnly {
            None
        } else {
            req.working_directory.clone()
        };
        let desired_has_mcp = req.mcp_bridge.is_some();
        let current_mcp_fp = fingerprint_mcp_bridge(req.mcp_bridge.as_ref());

        // Validate whether an existing handle is eligible for resume (`cwd`, `has_mcp`, and
        // `autonomy` must all match so PlanReadOnly and AutoEdit/ApprovalRequired sessions are
        // never cross-reused).
        let candidate_session_id = req.existing_handle.as_ref().and_then(|v| {
            if v.get("provider").and_then(Value::as_str) != Some("antigravity") {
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
            let autonomy_matches = match v.get("autonomy").and_then(Value::as_str) {
                Some(prev) => prev == req.effective_autonomy.as_str(),
                None => true,
            };
            (cwd_matches && mcp_matches && autonomy_matches).then(|| sid.to_string())
        });

        let session_pool_key = (req.org_id.clone(), req.session_id.clone());
        let pooled = {
            let mut pool = self.live_sessions.lock().unwrap_or_else(|e| e.into_inner());
            pool.remove(&session_pool_key)
        };

        let deadline = tokio::time::Instant::now() + req.timeout;
        let handshake_deadline =
            (tokio::time::Instant::now() + config.handshake_timeout).min(deadline);

        // Reuse an active healthy live child process when `(session_id, cwd, has_mcp, autonomy)`
        // and MCP credential fingerprint all match; otherwise terminate any stale pooled child and
        // establish a fresh ACP stdio connection (`initialize` -> `session/load` or `session/new`).
        let (mut live, resumed_session) = match pooled {
            Some(existing)
                if candidate_session_id.as_deref() == Some(existing.acp_session_id.as_str())
                    && existing.handle_cwd == effective_handle_cwd
                    && existing.has_mcp == desired_has_mcp
                    && existing.autonomy == req.effective_autonomy
                    && existing.mcp_fingerprint == current_mcp_fp
                    && existing.conn.is_alive() =>
            {
                (existing, true)
            }
            other => {
                if let Some(mut stale) = other {
                    stale.conn.terminate().await;
                }
                let connect_wd = effective_handle_cwd.as_deref().map(Path::new);
                let (mut conn, resolved_cwd_path) = transport.connect(connect_wd).await?;
                let Some(resolved_cwd) = resolved_cwd_path.to_str().map(str::to_string) else {
                    conn.terminate().await;
                    return Err(ChatProviderError::Unavailable {
                        reason: "ACP working directory is not valid UTF-8".to_string(),
                        retryable: false,
                    });
                };

                // 1. ACP `initialize` (id = 1) with autonomy-scoped `clientCapabilities`.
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
                        "clientCapabilities": build_acp_chat_client_capabilities(
                            req.effective_autonomy,
                            effective_handle_cwd.is_some(),
                        ),
                    }
                });
                if let Err(err) = conn.send_frame(init_msg).await {
                    conn.terminate().await;
                    return Err(err);
                }
                if let Err(err) = read_acp_handshake_response(
                    conn.as_mut(),
                    1,
                    "initialize",
                    handshake_deadline,
                    &mut cancel_rx,
                    &secret_refs,
                    false,
                )
                .await
                {
                    conn.terminate().await;
                    return Err(err);
                }

                // 2. `session/load` (when resuming compatible handle) or `session/new` (id = 2).
                let mcp_servers =
                    build_acp_chat_mcp_servers(&self.mcp_bin, req.mcp_bridge.as_ref());
                let (acp_session_id, resumed) = if let Some(prev_sid) = candidate_session_id {
                    let load_msg = json!({
                        "jsonrpc": "2.0",
                        "id": 2,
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
                        2,
                        "session/load",
                        handshake_deadline,
                        &mut cancel_rx,
                        &secret_refs,
                        true,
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
                    (resolved_sid, true)
                } else {
                    let new_msg = json!({
                        "jsonrpc": "2.0",
                        "id": 2,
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
                        2,
                        "session/new",
                        handshake_deadline,
                        &mut cancel_rx,
                        &secret_refs,
                        false,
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
                            reason: "antigravity ACP `session/new` response omitted `sessionId`"
                                .to_string(),
                            retryable: true,
                        });
                    };
                    (sid, false)
                };

                (
                    LiveAcpSession {
                        conn,
                        acp_session_id,
                        handle_cwd: effective_handle_cwd.clone(),
                        has_mcp: desired_has_mcp,
                        autonomy: req.effective_autonomy,
                        mcp_fingerprint: current_mcp_fp,
                        next_rpc_id: 3,
                    },
                    resumed,
                )
            }
        };

        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: RuntimeKind::Antigravity,
                model: req.model.clone(),
                resumed_session,
            })
            .await;

        let prompt_rpc_id = live.next_rpc_id;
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

        let mut accumulated = String::new();
        let cancel_grace = config.cancel_grace;
        let approval_timeout = req.approval_timeout.unwrap_or(req.timeout);

        // Helper closure-free async cancel drain: sends `session/cancel`, drains for up to
        // `cancel_grace`, terminates process group cleanly, and returns `Interrupted`.
        async fn graceful_acp_cancel(
            live: &mut LiveAcpSession,
            prompt_rpc_id: u64,
            cancel_grace: Duration,
            accumulated: &mut String,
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
                            if let Some(ChatTurnEvent::DeltaText { delta }) =
                                normalize_acp_notification(method, &params)
                            {
                                let safe = sanitize_provider_text(&delta, secrets);
                                if !safe.is_empty() {
                                    accumulated.push_str(&safe);
                                    let _ = event_tx
                                        .send(ChatTurnEvent::DeltaText { delta: safe })
                                        .await;
                                }
                            }
                        }
                    }
                    _ => break,
                }
            }
            live.conn.terminate().await;
            let partial = (!accumulated.trim().is_empty()).then(|| accumulated.clone());
            ChatProviderError::Interrupted {
                partial_text: partial,
                reason: sanitize_provider_text(&reason, secrets),
            }
        }

        loop {
            let pending_cancel = cancel_rx.borrow().clone();
            if let Some(reason) = pending_cancel {
                return Err(graceful_acp_cancel(
                    &mut live,
                    prompt_rpc_id,
                    cancel_grace,
                    &mut accumulated,
                    &event_tx,
                    &secret_refs,
                    reason,
                )
                .await);
            }

            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                let cancel_note = json!({
                    "jsonrpc": "2.0",
                    "method": "session/cancel",
                    "params": { "sessionId": live.acp_session_id }
                });
                let _ = live.conn.send_frame(cancel_note).await;
                live.conn.terminate().await;
                return Err(ChatProviderError::Unavailable {
                    reason: "antigravity ACP chat turn timed out".to_string(),
                    retryable: true,
                });
            }

            let frame = tokio::select! {
                _ = cancel_rx.changed() => {
                    let reason = cancel_rx
                        .borrow()
                        .clone()
                        .unwrap_or_else(|| "interrupted by owner".to_string());
                    return Err(graceful_acp_cancel(
                        &mut live,
                        prompt_rpc_id,
                        cancel_grace,
                        &mut accumulated,
                        &event_tx,
                        &secret_refs,
                        reason,
                    )
                    .await);
                }
                res = timeout(remaining, live.conn.recv_frame()) => match res {
                    Err(_) => {
                        let cancel_note = json!({
                            "jsonrpc": "2.0",
                            "method": "session/cancel",
                            "params": { "sessionId": live.acp_session_id }
                        });
                        let _ = live.conn.send_frame(cancel_note).await;
                        live.conn.terminate().await;
                        return Err(ChatProviderError::Unavailable {
                            reason: "antigravity ACP chat turn timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        live.conn.terminate().await;
                        return Err(err);
                    }
                    Ok(Ok(None)) => {
                        live.conn.terminate().await;
                        if let Some(reason) = cancel_rx.borrow().clone() {
                            return Err(ChatProviderError::Interrupted {
                                partial_text: (!accumulated.trim().is_empty())
                                    .then_some(accumulated),
                                reason: sanitize_provider_text(&reason, &secret_refs),
                            });
                        }
                        return Err(ChatProviderError::Unavailable {
                            reason: "antigravity ACP process closed before turn completed"
                                .to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Ok(Some(val))) => val,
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
                    let (action, summary) = classify_acp_permission_request(&params, &secret_refs);
                    let allow = match req.effective_autonomy {
                        ChatAutonomyMode::PlanReadOnly => {
                            let _ = event_tx
                                .send(ChatTurnEvent::ApprovalResolved {
                                    decision_card_id: None,
                                    approved: false,
                                    resolution: "declined_read_only".to_string(),
                                    reason: Some(
                                        "permission request blocked under plan_read_only autonomy"
                                            .to_string(),
                                    ),
                                })
                                .await;
                            false
                        }
                        ChatAutonomyMode::AutoEdit
                            if should_auto_approve_in_auto_edit(
                                action,
                                effective_handle_cwd.is_some(),
                            ) =>
                        {
                            let _ = event_tx
                                .send(ChatTurnEvent::ApprovalResolved {
                                    decision_card_id: None,
                                    approved: true,
                                    resolution: "auto_approved".to_string(),
                                    reason: Some(
                                        "permitted under auto_edit workspace autonomy".to_string(),
                                    ),
                                })
                                .await;
                            true
                        }
                        _ => {
                            if let Some(ref bridge) = req.approval_bridge {
                                match bridge
                                    .request_approval(ChatApprovalRequest {
                                        action,
                                        summary: summary.clone(),
                                        repository: req.repository.clone(),
                                    })
                                    .await
                                {
                                    None => false,
                                    Some(mut pending) => {
                                        let card_id = pending.decision_card_id().clone();
                                        let now = tokio::time::Instant::now();
                                        let appr_deadline = (now + approval_timeout).min(deadline);
                                        let wait = appr_deadline.saturating_duration_since(now);
                                        let wait_res = tokio::select! {
                                            _ = cancel_rx.changed() => {
                                                drop(pending);
                                                let reject_reply = build_acp_chat_permission_response(
                                                    req_id,
                                                    &params,
                                                    false,
                                                );
                                                let _ = live.conn.send_frame(reject_reply).await;
                                                let reason = cancel_rx
                                                    .borrow()
                                                    .clone()
                                                    .unwrap_or_else(|| "interrupted by owner".to_string());
                                                return Err(graceful_acp_cancel(
                                                    &mut live,
                                                    prompt_rpc_id,
                                                    cancel_grace,
                                                    &mut accumulated,
                                                    &event_tx,
                                                    &secret_refs,
                                                    reason,
                                                )
                                                .await);
                                            }
                                            res = timeout(wait, pending.receiver_mut()) => res,
                                        };
                                        drop(pending);
                                        match wait_res {
                                            Ok(Ok(ChatApprovalDecision::Approved { .. })) => true,
                                            Ok(Ok(ChatApprovalDecision::Rejected { .. }))
                                            | Ok(Err(_)) => false,
                                            Err(_) => {
                                                if tokio::time::Instant::now() >= deadline {
                                                    let reject_reply =
                                                        build_acp_chat_permission_response(
                                                            req_id, &params, false,
                                                        );
                                                    let _ =
                                                        live.conn.send_frame(reject_reply).await;
                                                    let cancel_note = json!({
                                                        "jsonrpc": "2.0",
                                                        "method": "session/cancel",
                                                        "params": { "sessionId": live.acp_session_id }
                                                    });
                                                    let _ = live.conn.send_frame(cancel_note).await;
                                                    live.conn.terminate().await;
                                                    return Err(ChatProviderError::Unavailable {
                                                        reason: "antigravity ACP chat turn timed out waiting for approval"
                                                            .to_string(),
                                                        retryable: true,
                                                    });
                                                }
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
                                                false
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
                                false
                            }
                        }
                    };
                    let reply = build_acp_chat_permission_response(req_id, &params, allow);
                    if let Err(err) = live.conn.send_frame(reply).await {
                        live.conn.terminate().await;
                        return Err(err);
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
                if let Some(err_val) = frame.get("error").filter(|v| !v.is_null()) {
                    let raw = err_val
                        .get("message")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| err_val.to_string());
                    live.conn.terminate().await;
                    return Err(ChatProviderError::Unavailable {
                        reason: format!(
                            "antigravity ACP `session/prompt` error: {}",
                            sanitize_provider_text(&raw, &secret_refs)
                        ),
                        retryable: true,
                    });
                }
                let result = frame.get("result").cloned().unwrap_or_else(|| json!({}));
                let stop_reason = result
                    .get("stopReason")
                    .and_then(Value::as_str)
                    .unwrap_or("end_turn");
                match stop_reason {
                    "end_turn" => {
                        let resolved_text = if !accumulated.trim().is_empty() {
                            accumulated
                        } else {
                            let direct = result
                                .get("text")
                                .or_else(|| result.get("output"))
                                .and_then(Value::as_str)
                                .map(|s| sanitize_provider_text(s, &secret_refs))
                                .unwrap_or_default();
                            if !direct.is_empty() {
                                let _ = event_tx
                                    .send(ChatTurnEvent::DeltaText {
                                        delta: direct.clone(),
                                    })
                                    .await;
                            }
                            direct
                        };
                        let final_model = result
                            .get("model")
                            .and_then(Value::as_str)
                            .map(|m| sanitize_provider_text(m, &secret_refs))
                            .or(req.model);
                        let new_handle = json!({
                            "provider": "antigravity",
                            "session_id": live.acp_session_id,
                            "cwd": effective_handle_cwd,
                            "has_mcp": desired_has_mcp,
                            "autonomy": req.effective_autonomy.as_str(),
                        });
                        if live.conn.is_alive() {
                            let replaced = {
                                let mut pool =
                                    self.live_sessions.lock().unwrap_or_else(|e| e.into_inner());
                                pool.insert(session_pool_key, live)
                            };
                            if let Some(mut replaced) = replaced {
                                replaced.conn.terminate().await;
                            }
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
                        live.conn.terminate().await;
                        return Err(ChatProviderError::Interrupted {
                            partial_text: (!accumulated.trim().is_empty()).then_some(accumulated),
                            reason: cancel_rx
                                .borrow()
                                .clone()
                                .unwrap_or_else(|| "antigravity ACP turn cancelled".to_string()),
                        });
                    }
                    "refusal" => {
                        live.conn.terminate().await;
                        return Err(ChatProviderError::Unavailable {
                            reason: "antigravity ACP refused prompt".to_string(),
                            retryable: false,
                        });
                    }
                    other => {
                        live.conn.terminate().await;
                        return Err(ChatProviderError::Unavailable {
                            reason: format!(
                                "antigravity ACP returned unexpected stopReason `{}`",
                                sanitize_provider_text(other, &secret_refs)
                            ),
                            retryable: true,
                        });
                    }
                }
            }

            // 3. Notifications (`method` present, no non-null `id`).
            if let Some(method) = frame.get("method").and_then(Value::as_str) {
                let params = frame.get("params").cloned().unwrap_or_else(|| json!({}));
                match normalize_acp_notification(method, &params) {
                    Some(ChatTurnEvent::DeltaText { delta }) => {
                        let safe = sanitize_provider_text(&delta, &secret_refs);
                        if !safe.is_empty() {
                            accumulated.push_str(&safe);
                            let _ = event_tx
                                .send(ChatTurnEvent::DeltaText { delta: safe })
                                .await;
                        }
                    }
                    Some(ChatTurnEvent::ToolCallStarted {
                        call_id,
                        tool_name,
                        summary,
                    }) => {
                        let _ = event_tx
                            .send(ChatTurnEvent::ToolCallStarted {
                                call_id: sanitize_provider_text(&call_id, &secret_refs),
                                tool_name: sanitize_provider_text(&tool_name, &secret_refs),
                                summary: summary.map(|s| sanitize_provider_text(&s, &secret_refs)),
                            })
                            .await;
                    }
                    Some(ChatTurnEvent::ToolCallCompleted {
                        call_id,
                        tool_name,
                        succeeded,
                        summary,
                    }) => {
                        let _ = event_tx
                            .send(ChatTurnEvent::ToolCallCompleted {
                                call_id: sanitize_provider_text(&call_id, &secret_refs),
                                tool_name: sanitize_provider_text(&tool_name, &secret_refs),
                                succeeded,
                                summary: summary.map(|s| sanitize_provider_text(&s, &secret_refs)),
                            })
                            .await;
                    }
                    Some(other_ev) => {
                        let _ = event_tx.send(other_ev).await;
                    }
                    None => {}
                }
            }
        }
    }

    async fn steer_turn(
        &self,
        _session_id: &ChatSessionId,
        _turn_id: &ChatTurnId,
        _guidance: &str,
    ) -> Result<(), ChatProviderError> {
        Err(ChatProviderError::UnsupportedCapability(
            "antigravity ACP provider does not support mid-turn steer",
        ))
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

fn build_codex_mcp_config(cfg: &CodexAdapterConfig, bridge: &McpBridgeConfig) -> Value {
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
    json!({
        "mcp_servers": {
            "dispatch": {
                "command": cfg.mcp_bin.trim(),
                "args": [],
                "env": Value::Object(env_obj),
            }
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
                ("workspace-write", "never")
            } else {
                ("read-only", "never")
            }
        }
    }
}

/// First-class Codex `app-server` v2 WebSocket chat provider supporting streaming, session resume
/// (`thread/resume`), scoped stdio MCP bridge config, mid-turn `turn/steer`, and `turn/interrupt`.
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

        let mut ws_req = cfg.ws_url.as_str().into_client_request().map_err(|err| {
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

        let (mut ws, _) = timeout(
            cfg.connect_timeout,
            connect_async_with_config(ws_req, Some(ws_cfg), false),
        )
        .await
        .map_err(|_| ChatProviderError::Unavailable {
            reason: "timed out connecting to codex app-server".to_string(),
            retryable: true,
        })?
        .map_err(|err| ChatProviderError::Unavailable {
            reason: redact_secrets(&err.to_string(), &secret_refs),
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
        //    whenever `working_directory` or MCP attachment changed (e.g. across PlanReadOnly <->
        //    ApprovalRequired/AutoEdit transitions).
        let (sandbox_mode, approval_policy) =
            codex_autonomy_params(req.effective_autonomy, req.working_directory.is_some());
        let desired_has_mcp = req.mcp_bridge.is_some();
        let existing_thread_id = req.existing_handle.as_ref().and_then(|v| {
            let tid = v.get("thread_id").and_then(Value::as_str)?;
            let handle_cwd = v.get("cwd").and_then(Value::as_str);
            let cwd_matches = handle_cwd == req.working_directory.as_deref();
            let mcp_matches = match v.get("has_mcp").and_then(Value::as_bool) {
                Some(prev_has_mcp) => prev_has_mcp == desired_has_mcp,
                None => desired_has_mcp,
            };
            (cwd_matches && mcp_matches).then(|| tid.to_string())
        });

        let mcp_config = req
            .mcp_bridge
            .as_ref()
            .map(|bridge| build_codex_mcp_config(&cfg, bridge));

        let (thread_id, resumed_session) = if let Some(tid) = existing_thread_id {
            let mut resume_params = serde_json::Map::new();
            resume_params.insert("threadId".to_string(), json!(tid));
            resume_params.insert("sandbox".to_string(), json!(sandbox_mode));
            resume_params.insert("approvalPolicy".to_string(), json!(approval_policy));
            if let Some(ref config_val) = mcp_config {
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
            start_params.insert("ephemeral".to_string(), Value::Bool(false));
            start_params.insert("sandbox".to_string(), json!(sandbox_mode));
            start_params.insert("approvalPolicy".to_string(), json!(approval_policy));
            if let Some(ref cwd) = req.working_directory {
                start_params.insert("cwd".to_string(), json!(cwd));
            }
            if let Some(ref model) = req.model {
                start_params.insert("model".to_string(), json!(model));
            }
            if let Some(ref config_val) = mcp_config {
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
                model: req.model.clone(),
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

        let turn_start = json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "turn/start",
            "params": {
                "threadId": thread_id,
                "approvalPolicy": approval_policy,
                "input": [{ "type": "text", "text": build_harness_prompt(&req) }],
            }
        });
        send_codex_json(&mut ws, &turn_start, cfg.request_timeout, &secret_refs).await?;

        let mut next_rpc_id: u64 = 10;
        let mut remote_turn_id: Option<String> = None;
        let mut pending_controls: VecDeque<CodexControlCmd> = VecDeque::new();
        let mut pending_acks: HashMap<u64, oneshot::Sender<Result<(), ChatProviderError>>> =
            HashMap::new();
        let mut accumulated = String::new();
        let mut final_model = req.model.clone();
        let mut interrupted_reason: Option<String> = None;
        let deadline = tokio::time::Instant::now() + req.timeout;
        let approval_timeout = req.approval_timeout.unwrap_or(req.timeout);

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
                                "turnId": remote_tid,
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

            tokio::select! {
                Some(cmd) = ctrl_rx.recv() => {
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
                                let safe_partial = (!accumulated.trim().is_empty())
                                    .then(|| redact_secrets(&accumulated, &secret_refs));
                                break Err(ChatProviderError::Interrupted {
                                    partial_text: safe_partial,
                                    reason,
                                });
                            }
                            break Err(ChatProviderError::Unavailable {
                                reason: "codex websocket closed before turn completed".to_string(),
                                retryable: true,
                            });
                        }
                        Ok(Some(Err(err))) => {
                            break Err(ChatProviderError::Unavailable {
                                reason: redact_secrets(&err.to_string(), &secret_refs),
                                retryable: true,
                            });
                        }
                        Ok(Some(Ok(Message::Text(text)))) => {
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
                                            reason: redact_secrets(msg, &secret_refs),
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
                                            reason: redact_secrets(msg, &secret_refs),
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
                                    if lower_method.contains("approval") {
                                        let raw_summary = params
                                            .get("reason")
                                            .or_else(|| params.get("command"))
                                            .or_else(|| params.get("summary"))
                                            .and_then(Value::as_str)
                                            .map(str::to_string)
                                            .unwrap_or_else(|| {
                                                format!("Codex requested approval via `{method}`")
                                            });
                                        let action = classify_approval_action(method, &raw_summary);
                                        let summary =
                                            sanitize_provider_text(&raw_summary, &secret_refs);

                                        let mut interrupt_cmd_during_approval: Option<CodexControlCmd> = None;
                                        let decision = match req.effective_autonomy {
                                            ChatAutonomyMode::PlanReadOnly => {
                                                let _ = event_tx
                                                    .send(ChatTurnEvent::ApprovalResolved {
                                                        decision_card_id: None,
                                                        approved: false,
                                                        resolution: "declined_read_only"
                                                            .to_string(),
                                                        reason: Some(
                                                            "approval request blocked under plan_read_only autonomy"
                                                                .to_string(),
                                                        ),
                                                    })
                                                    .await;
                                                "decline"
                                            }
                                            ChatAutonomyMode::AutoEdit
                                                if should_auto_approve_in_auto_edit(
                                                    action,
                                                    req.working_directory.is_some(),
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
                                            _ => {
                                                if let Some(ref bridge) = req.approval_bridge {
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
                                                            let card_id =
                                                                pending.decision_card_id().clone();
                                                            let appr_deadline = (tokio::time::Instant::now()
                                                                + approval_timeout)
                                                                .min(deadline);
                                                            let resolved_decision = loop {
                                                                let wait = appr_deadline
                                                                    .saturating_duration_since(
                                                                        tokio::time::Instant::now(),
                                                                    );
                                                                if wait.is_zero() {
                                                                    if tokio::time::Instant::now()
                                                                        < deadline
                                                                    {
                                                                        let _ = event_tx
                                                                            .send(
                                                                                ChatTurnEvent::ApprovalResolved {
                                                                                    decision_card_id: Some(
                                                                                        card_id.clone(),
                                                                                    ),
                                                                                    approved: false,
                                                                                    resolution:
                                                                                        "timed_out"
                                                                                            .to_string(),
                                                                                    reason: Some(
                                                                                        "approval request timed out"
                                                                                            .to_string(),
                                                                                    ),
                                                                                },
                                                                            )
                                                                            .await;
                                                                    }
                                                                    break "decline";
                                                                }
                                                                tokio::select! {
                                                                    res = timeout(wait, pending.receiver_mut()) => {
                                                                        match res {
                                                                            Ok(Ok(ChatApprovalDecision::Approved { .. })) => {
                                                                                break "accept";
                                                                            }
                                                                            Ok(Ok(ChatApprovalDecision::Rejected { .. }))
                                                                            | Ok(Err(_)) => {
                                                                                break "decline";
                                                                            }
                                                                            Err(_) => {
                                                                                if tokio::time::Instant::now()
                                                                                    < deadline
                                                                                {
                                                                                    let _ = event_tx
                                                                                        .send(
                                                                                            ChatTurnEvent::ApprovalResolved {
                                                                                                decision_card_id: Some(
                                                                                                    card_id.clone(),
                                                                                                ),
                                                                                                approved: false,
                                                                                                resolution:
                                                                                                    "timed_out"
                                                                                                        .to_string(),
                                                                                                reason: Some(
                                                                                                    "approval request timed out"
                                                                                                        .to_string(),
                                                                                                ),
                                                                                            },
                                                                                        )
                                                                                        .await;
                                                                                }
                                                                                break "decline";
                                                                            }
                                                                        }
                                                                    }
                                                                    Some(cmd) = ctrl_rx.recv() => {
                                                                        match cmd {
                                                                            cmd @ CodexControlCmd::Interrupt { .. } => {
                                                                                interrupt_cmd_during_approval = Some(cmd);
                                                                                break "decline";
                                                                            }
                                                                            steer @ CodexControlCmd::Steer { .. } => {
                                                                                pending_controls.push_back(steer);
                                                                            }
                                                                        }
                                                                    }
                                                                }
                                                            };
                                                            drop(pending);
                                                            resolved_decision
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

                                        let reply = json!({
                                            "jsonrpc": "2.0",
                                            "id": rpc_req_id,
                                            "result": { "decision": decision }
                                        });
                                        let _ = send_codex_json(
                                            &mut ws,
                                            &reply,
                                            cfg.request_timeout,
                                            &secret_refs,
                                        )
                                        .await;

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
                                        if let Some(ref rtid) = remote_turn_id {
                                            while let Some(queued_cmd) =
                                                pending_controls.pop_front()
                                            {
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
                                match normalize_codex_notification(method, &params) {
                                    Some(ChatTurnEvent::DeltaText { delta }) => {
                                        let safe_delta = redact_secrets(&delta, &secret_refs);
                                        accumulated.push_str(&safe_delta);
                                        let _ = event_tx
                                            .send(ChatTurnEvent::DeltaText { delta: safe_delta })
                                            .await;
                                    }
                                    Some(ChatTurnEvent::TurnCompleted { final_text, model }) => {
                                        if final_model.is_none() {
                                            final_model = model;
                                        }
                                        let resolved_text = if final_text.trim().is_empty() {
                                            accumulated.clone()
                                        } else {
                                            redact_secrets(&final_text, &secret_refs)
                                        };
                                        break Ok(ChatProviderTurnOutput {
                                            new_handle: Some(json!({
                                                "provider": "codex",
                                                "thread_id": thread_id,
                                                "cwd": req.working_directory,
                                                "has_mcp": desired_has_mcp,
                                            })),
                                            final_text: (!resolved_text.trim().is_empty()).then_some(resolved_text),
                                            model: final_model,
                                            interrupted: false,
                                        });
                                    }
                                    Some(ChatTurnEvent::TurnInterrupted { partial_text, reason }) => {
                                        let resolved = partial_text
                                            .map(|t| redact_secrets(&t, &secret_refs))
                                            .or_else(|| {
                                                (!accumulated.trim().is_empty())
                                                    .then(|| redact_secrets(&accumulated, &secret_refs))
                                            });
                                        break Err(ChatProviderError::Interrupted {
                                            partial_text: resolved,
                                            reason: redact_secrets(&reason, &secret_refs),
                                        });
                                    }
                                    Some(ChatTurnEvent::TurnFailed { error, retryable }) => {
                                        break Err(ChatProviderError::Unavailable {
                                            reason: redact_secrets(&error, &secret_refs),
                                            retryable,
                                        });
                                    }
                                    Some(other_ev) => {
                                        let _ = event_tx.send(other_ev).await;
                                    }
                                    None => {}
                                }
                            }
                        }
                        Ok(Some(Ok(_))) => {}
                    }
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
                    let lower = msg.to_ascii_lowercase();
                    if allow_handle_expired
                        && (lower.contains("not found") || lower.contains("expired"))
                    {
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

/// Normalizes a Codex `app-server` v2 JSON-RPC notification into a [`ChatTurnEvent`].
pub fn normalize_codex_notification(method: &str, params: &Value) -> Option<ChatTurnEvent> {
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
            let tool_name = item
                .get("name")
                .or_else(|| item.get("type"))
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .to_string();
            let summary = item
                .get("summary")
                .or_else(|| item.get("command"))
                .and_then(Value::as_str)
                .map(str::to_string);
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
            let tool_name = item
                .get("name")
                .or_else(|| item.get("type"))
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .to_string();
            let succeeded = item
                .get("status")
                .and_then(Value::as_str)
                .map(|s| !matches!(s, "failed" | "error"))
                .unwrap_or(true);
            let summary = item
                .get("summary")
                .and_then(Value::as_str)
                .map(str::to_string);
            Some(ChatTurnEvent::ToolCallCompleted {
                call_id,
                tool_name,
                succeeded,
                summary,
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
    client: Option<reqwest::Client>,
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
            client: None,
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
        let client = build_secure_http_client(config.request_timeout, &config.user_agent).map_err(
            |err| ChatProviderError::Unavailable {
                reason: err.to_string(),
                retryable: false,
            },
        )?;
        Ok(Self {
            config: Some(config),
            base_url: Some(base_url),
            client: Some(client),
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
    };
}

/// Extracts the latest non-empty assistant reply from a Cursor Cloud
/// `GET /v0/agents/{id}/conversation` payload.
fn extract_cursor_conversation_reply(val: &Value) -> Option<String> {
    let messages = val
        .get("messages")
        .and_then(Value::as_array)
        .or_else(|| val.as_array())?;
    for msg in messages.iter().rev() {
        let is_assistant = msg.get("type").and_then(Value::as_str).is_some_and(|t| {
            let lower = t.trim().to_ascii_lowercase();
            lower == "assistant_message" || lower == "assistant"
        }) || msg
            .get("role")
            .and_then(Value::as_str)
            .is_some_and(|r| r.trim().eq_ignore_ascii_case("assistant"));
        if !is_assistant {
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
            return Some(t);
        }
    }
    None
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
        let (Some(cfg), Some(base_url), Some(client)) = (
            self.config.as_ref(),
            self.base_url.as_ref(),
            self.client.as_ref(),
        ) else {
            return Err(ChatProviderError::Unconfigured);
        };
        let secrets = [cfg.api_key.expose()];
        let mut auth_val =
            HeaderValue::from_str(&cfg.api_key.bearer_header_value()).map_err(|_| {
                ChatProviderError::Unavailable {
                    reason: "invalid cursor cloud API key header".to_string(),
                    retryable: false,
                }
            })?;
        auth_val.set_sensitive(true);

        let existing_agent_id = req.existing_handle.as_ref().and_then(|v| {
            if v.get("provider").and_then(Value::as_str) != Some("cursor_cloud") {
                return None;
            }
            let handle_repo = v.get("repository").and_then(Value::as_str);
            if handle_repo.is_some() && handle_repo != req.repository.as_deref() {
                return None;
            }
            v.get("agent_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });
        let resumed_session = existing_agent_id.is_some();

        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: RuntimeKind::CursorCloud,
                model: req.model.clone(),
                resumed_session,
            })
            .await;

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

        let deadline = tokio::time::Instant::now() + req.timeout;
        let prompt_text = build_harness_prompt(&req);

        let (remote_id, parsed) = if let Some(prev_agent_id) = existing_agent_id {
            let followup_url = build_session_url(
                base_url,
                &["v0", "agents"],
                &prev_agent_id,
                &["followup"],
                RuntimeKind::CursorCloud,
            )
            .map_err(|err| ChatProviderError::Unavailable {
                reason: err.to_string(),
                retryable: false,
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
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(remaining, send_fut) => match res {
                    Err(_) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud followup request timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: redact_secrets(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(r)) => r,
                }
            };
            if !resp.status().is_success() {
                let status = resp.status().as_u16();
                let snippet = read_redacted_error_snippet(&mut resp, &secrets).await;
                if matches!(status, 404 | 409 | 410) {
                    return Err(ChatProviderError::HandleExpired {
                        reason: format!("cursor cloud followup HTTP {status}: {snippet}"),
                    });
                }
                return Err(ChatProviderError::Unavailable {
                    reason: format!("cursor cloud followup HTTP {status}: {snippet}"),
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
                            reason: "cursor cloud followup response timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: err.to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Ok(bytes)) => bytes,
                }
            };
            let parsed = if raw_bytes.iter().all(|b| b.is_ascii_whitespace()) {
                json!({ "id": prev_agent_id })
            } else {
                serde_json::from_slice::<Value>(&raw_bytes).map_err(|_| {
                    ChatProviderError::Unavailable {
                        reason: "cursor cloud followup returned invalid JSON".to_string(),
                        retryable: true,
                    }
                })?
            };
            let resolved_id = parsed
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&prev_agent_id)
                .to_string();
            (resolved_id, parsed)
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
                            reason: redact_secrets(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(r)) => r,
                }
            };

            if !resp.status().is_success() {
                let status = resp.status().as_u16();
                let snippet = read_redacted_error_snippet(&mut resp, &secrets).await;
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
                            reason: err.to_string(),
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
            (remote_id, parsed)
        };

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

        let fallback_summary = loop {
            if *cancel_rx.borrow() || cancel_rx.has_changed().unwrap_or(false) {
                stop_remote(base_url, &remote_id, client, &auth_val).await;
                return Err(ChatProviderError::Interrupted {
                    partial_text: None,
                    reason: "interrupted by owner".to_string(),
                });
            }
            if let Some(terminal) = parse_terminal(&latest_payload) {
                break terminal?;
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
                            reason: redact_secrets(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(resp)) => resp,
                }
            };
            if !poll_resp.status().is_success() {
                let status = poll_resp.status().as_u16();
                let snippet = timeout(
                    Duration::from_secs(5),
                    read_redacted_error_snippet(&mut poll_resp, &secrets),
                )
                .await
                .unwrap_or_else(|_| "error body read timed out".to_string());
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
                            reason: err.to_string(),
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

        // Retrieve the actual assistant reply from `GET /v0/agents/{id}/conversation`, falling
        // back cleanly to `fallback_summary` when unavailable or empty.
        let mut final_reply = fallback_summary;
        let conv_remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if !conv_remaining.is_zero()
            && let Ok(conv_url) = build_session_url(
                base_url,
                &["v0", "agents"],
                &remote_id,
                &["conversation"],
                RuntimeKind::CursorCloud,
            )
        {
            let conv_fut = client
                .get(conv_url)
                .header(AUTHORIZATION, auth_val.clone())
                .send();
            let conv_resp = tokio::select! {
                _ = cancel_rx.changed() => {
                    return Err(ChatProviderError::Interrupted {
                        partial_text: Some(final_reply),
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(conv_remaining, conv_fut) => res.ok().and_then(Result::ok),
            };
            if let Some(mut resp) = conv_resp
                && resp.status().is_success()
            {
                let conv_body_rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                if !conv_body_rem.is_zero() {
                    let conv_bytes = tokio::select! {
                        _ = cancel_rx.changed() => {
                            return Err(ChatProviderError::Interrupted {
                                partial_text: Some(final_reply),
                                reason: "interrupted by owner".to_string(),
                            });
                        }
                        res = timeout(
                            conv_body_rem,
                            read_bounded_http_body(
                                &mut resp,
                                cfg.max_response_bytes,
                                RuntimeKind::CursorCloud,
                                &secrets,
                            ),
                        ) => res.ok().and_then(Result::ok),
                    };
                    if let Some(bytes) = conv_bytes
                        && let Ok(conv_val) = serde_json::from_slice::<Value>(&bytes)
                        && let Some(raw_reply) = extract_cursor_conversation_reply(&conv_val)
                    {
                        let clean_reply = sanitize_provider_text(&raw_reply, &secrets);
                        if !clean_reply.trim().is_empty() {
                            final_reply = clean_reply;
                        }
                    }
                }
            }
        }

        let _ = event_tx
            .send(ChatTurnEvent::DeltaText {
                delta: final_reply.clone(),
            })
            .await;

        Ok(ChatProviderTurnOutput {
            new_handle: Some(json!({
                "provider": "cursor_cloud",
                "agent_id": remote_id,
                "repository": req.repository,
            })),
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
        }
    }

    pub fn push_behavior(&self, behavior: MockTurnBehavior) {
        self.script
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(behavior);
    }

    pub fn calls(&self) -> Vec<RecordedMockTurnCall> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).clone()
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_class_providers_declare_honest_capabilities_and_degrade_when_unconfigured() {
        let reg = HarnessProviderRegistry::default_unconfigured();
        let descriptors = reg.list_descriptors();
        assert_eq!(descriptors.len(), 3);

        let codex = reg.get(RuntimeKind::Codex).unwrap().descriptor();
        assert!(!codex.configured);
        assert!(codex.capabilities.supports_streaming);
        assert!(codex.capabilities.supports_session_resume);
        assert!(codex.capabilities.supports_mcp);
        assert!(codex.capabilities.supports_steer);
        assert!(codex.capabilities.supports_interrupt);
        assert!(codex.capabilities.supports_worktree_edits);

        let cursor = reg.get(RuntimeKind::CursorCloud).unwrap().descriptor();
        assert!(!cursor.configured);
        assert!(!cursor.capabilities.supports_streaming);
        assert!(cursor.capabilities.supports_session_resume);
        assert!(!cursor.capabilities.supports_mcp);
        assert!(!cursor.capabilities.supports_steer);
        assert!(cursor.capabilities.supports_interrupt);
        assert!(!cursor.capabilities.supports_worktree_edits);

        let agy = reg.get(RuntimeKind::Antigravity).unwrap().descriptor();
        assert!(!agy.configured);
        assert!(agy.capabilities.supports_streaming);
        assert!(agy.capabilities.supports_session_resume);
        assert!(agy.capabilities.supports_mcp);
        assert!(!agy.capabilities.supports_steer);
        assert!(agy.capabilities.supports_interrupt);
        assert!(agy.capabilities.supports_worktree_edits);
    }

    #[test]
    fn codex_notification_normalization_covers_delta_tools_and_terminal_events() {
        let delta =
            normalize_codex_notification("item/agentMessage/delta", &json!({ "delta": "hello " }))
                .unwrap();
        assert_eq!(delta.kind(), ChatTurnEventKind::DeltaText);
        assert_eq!(delta.to_payload_json()["delta"], "hello ");

        let started = normalize_codex_notification(
            "item/started",
            &json!({ "item": { "id": "tc_1", "name": "read_file", "summary": "README.md" } }),
        )
        .unwrap();
        assert_eq!(started.kind(), ChatTurnEventKind::ToolCallStarted);

        let completed = normalize_codex_notification(
            "item/completed",
            &json!({ "item": { "id": "tc_1", "name": "read_file", "status": "completed" } }),
        )
        .unwrap();
        assert_eq!(completed.kind(), ChatTurnEventKind::ToolCallCompleted);

        let done = normalize_codex_notification(
            "turn/completed",
            &json!({ "status": "completed", "finalText": "Done.", "model": "gpt-5.3-codex" }),
        )
        .unwrap();
        assert_eq!(done.kind(), ChatTurnEventKind::TurnCompleted);

        let interrupted = normalize_codex_notification(
            "turn/completed",
            &json!({ "status": "interrupted", "partialText": "Half" }),
        )
        .unwrap();
        assert_eq!(interrupted.kind(), ChatTurnEventKind::TurnInterrupted);

        let failed = normalize_codex_notification(
            "turn/failed",
            &json!({ "error": "upstream timeout", "retryable": true }),
        )
        .unwrap();
        assert_eq!(failed.kind(), ChatTurnEventKind::TurnFailed);
    }

    #[tokio::test]
    async fn unconfigured_providers_return_unconfigured_and_honest_steer_errors() {
        let session_id = ChatSessionId::new("chat_1").unwrap();
        let turn_id = ChatTurnId::new("turn_1").unwrap();
        let req = ChatProviderTurnRequest {
            org_id: OrgId::new("org_1").unwrap(),
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            turn_seq: 1,
            agent_id: AgentId::new("agent_1").unwrap(),
            agent_name: "Builder".to_string(),
            agent_role: "Engineer".to_string(),
            model: None,
            profile: None,
            prompt: "Hello".to_string(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: ChatAutonomyMode::ApprovalRequired,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge: None,
            timeout: Duration::from_secs(5),
            approval_bridge: None,
            approval_timeout: None,
        };

        let reg = HarnessProviderRegistry::default_unconfigured();
        for kind in RuntimeKind::ALL {
            let provider = reg.get(kind).unwrap();
            let (tx, _rx) = mpsc::channel(8);
            let err = provider.run_turn(req.clone(), tx).await.unwrap_err();
            assert_eq!(err, ChatProviderError::Unconfigured);
        }

        let agy = reg.get(RuntimeKind::Antigravity).unwrap();
        assert!(matches!(
            agy.steer_turn(&session_id, &turn_id, "adjust").await,
            Err(ChatProviderError::UnsupportedCapability(_))
        ));
        let cursor = reg.get(RuntimeKind::CursorCloud).unwrap();
        assert!(matches!(
            cursor.steer_turn(&session_id, &turn_id, "adjust").await,
            Err(ChatProviderError::UnsupportedCapability(_))
        ));
    }

    #[tokio::test]
    async fn codex_chat_provider_enforces_autonomy_mcp_env_approval_decline_and_ws_eof() {
        // Bind a mock Codex app-server WebSocket on loopback.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            // Connection 1: thread/start with PlanReadOnly + approval request -> decline -> completed.
            let (stream1, _) = listener.accept().await.unwrap();
            let mut ws1 = tokio_tungstenite::accept_async(stream1).await.unwrap();
            let mut saw_sandbox_ro = false;
            let mut saw_server_url_env = false;
            let mut saw_approval_declined = false;

            while let Some(Ok(Message::Text(txt))) = ws1.next().await {
                let val: Value = serde_json::from_str(&txt).unwrap();
                match val.get("method").and_then(Value::as_str) {
                    Some("initialize") => {
                        ws1.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": val["id"], "result": {} })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("thread/start") => {
                        let params = &val["params"];
                        saw_sandbox_ro = params["sandbox"] == "read-only"
                            && params["approvalPolicy"] == "untrusted";
                        let env_obj = &params["config"]["mcp_servers"]["dispatch"]["env"];
                        saw_server_url_env = env_obj["DISPATCH_SERVER_URL"]
                            == "https://dispatch.example.test"
                            && env_obj.get("DISPATCH_MCP_URL").is_none();
                        ws1.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": val["id"],
                                "result": { "thread": { "id": "thr_codex_1" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("turn/start") => {
                        ws1.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": val["id"],
                                "result": { "turn": { "id": "rt_1" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        // Send a server-to-client approval request; provider must decline fail-closed.
                        ws1.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": 900,
                                "method": "item/commandExecution/requestApproval",
                                "params": { "command": "rm -rf /tmp/x" }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    None if val.get("id").and_then(Value::as_u64) == Some(900) => {
                        saw_approval_declined = val["result"]["decision"] == "decline";
                        ws1.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "turn/completed",
                                "params": { "status": "completed", "finalText": "Done safely" }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        break;
                    }
                    _ => {}
                }
            }
            assert!(
                saw_sandbox_ro,
                "Codex thread/start must enforce PlanReadOnly sandbox"
            );
            assert!(
                saw_server_url_env,
                "Codex MCP env must set DISPATCH_SERVER_URL"
            );
            assert!(
                saw_approval_declined,
                "Codex must fail-closed decline approval RPC"
            );

            // Connection 2: unexpected WS close before turn/completed must fail with Unavailable.
            let (stream2, _) = listener.accept().await.unwrap();
            let mut ws2 = tokio_tungstenite::accept_async(stream2).await.unwrap();
            while let Some(Ok(Message::Text(txt))) = ws2.next().await {
                let val: Value = serde_json::from_str(&txt).unwrap();
                match val.get("method").and_then(Value::as_str) {
                    Some("initialize") => {
                        ws2.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": val["id"], "result": {} })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("thread/resume") => {
                        assert!(
                            val["params"]["config"]["mcp_servers"]["dispatch"]["env"]["DISPATCH_WORKER_TOKEN"]
                                == "dsp_wrk_fresh_2",
                            "thread/resume must refresh ephemeral MCP credentials"
                        );
                        ws2.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": val["id"],
                                "result": { "thread": { "id": "thr_codex_1" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("turn/start") => {
                        let _ = ws2.close(None).await;
                        break;
                    }
                    _ => {}
                }
            }
        });

        let provider = CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
            .expect("valid loopback codex config");

        let mut bridge1 = McpBridgeConfig::new(
            "https://dispatch.example.test",
            RuntimeSecret::new("dsp_wrk_fresh_1"),
        );
        bridge1.extra_env.insert(
            "DISPATCH_MCP_URL".to_string(),
            "https://should-be-stripped".to_string(),
        );

        let base_req = ChatProviderTurnRequest {
            org_id: OrgId::new("org_1").unwrap(),
            session_id: ChatSessionId::new("chat_1").unwrap(),
            turn_id: ChatTurnId::new("turn_1").unwrap(),
            turn_seq: 1,
            agent_id: AgentId::new("agent_1").unwrap(),
            agent_name: "Codex".into(),
            agent_role: "Engineer".into(),
            model: None,
            profile: None,
            prompt: "Plan".into(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: ChatAutonomyMode::PlanReadOnly,
            working_directory: None,
            repository: Some("acme/core".into()),
            base_ref: None,
            existing_handle: None,
            mcp_bridge: Some(bridge1),
            timeout: Duration::from_secs(5),
            approval_bridge: None,
            approval_timeout: None,
        };

        let (tx1, mut rx1) = mpsc::channel(16);
        let out1 = provider
            .run_turn(base_req.clone(), tx1)
            .await
            .expect("turn 1 should complete");
        assert_eq!(out1.final_text.as_deref(), Some("Done safely"));
        let mut saw_declined_ro = false;
        let mut saw_approval_requested = false;
        while let Ok(ev) = rx1.try_recv() {
            match ev {
                ChatTurnEvent::ApprovalResolved {
                    approved: false,
                    resolution,
                    ..
                } if resolution == "declined_read_only" => {
                    saw_declined_ro = true;
                }
                ChatTurnEvent::ApprovalRequested { .. } => {
                    saw_approval_requested = true;
                }
                _ => {}
            }
        }
        assert!(
            saw_declined_ro && !saw_approval_requested,
            "PlanReadOnly must fail-closed deny without prompting"
        );

        let mut req2 = base_req;
        req2.turn_id = ChatTurnId::new("turn_2").unwrap();
        req2.turn_seq = 2;
        req2.existing_handle = out1.new_handle;
        req2.mcp_bridge = Some(McpBridgeConfig::new(
            "https://dispatch.example.test",
            RuntimeSecret::new("dsp_wrk_fresh_2"),
        ));
        let (tx2, _rx2) = mpsc::channel(16);
        let err2 = provider
            .run_turn(req2, tx2)
            .await
            .expect_err("unexpected WS close before turn/completed must fail");
        assert!(
            matches!(
                err2,
                ChatProviderError::Unavailable {
                    retryable: true,
                    ..
                }
            ),
            "expected Unavailable(retryable=true), got: {err2:?}"
        );

        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn codex_provider_handles_colliding_approval_id_3_and_restarts_on_cwd_or_mcp_mismatch() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            // Connection 1: server-to-client approval RPC reuses id=3 (same id as client turn/start).
            // Also verify turn/start does NOT send redundant `sandbox`.
            let (stream1, _) = listener.accept().await.unwrap();
            let mut ws1 = tokio_tungstenite::accept_async(stream1).await.unwrap();
            let mut saw_declined_id_3 = false;
            let mut saw_no_sandbox_on_turn_start = false;
            while let Some(Ok(Message::Text(txt))) = ws1.next().await {
                let val: Value = serde_json::from_str(&txt).unwrap();
                match val.get("method").and_then(Value::as_str) {
                    Some("initialize") => {
                        ws1.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": val["id"], "result": {} })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("thread/start") => {
                        ws1.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": val["id"],
                                "result": { "thread": { "id": "thr_collide_1" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("turn/start") => {
                        saw_no_sandbox_on_turn_start = val["params"].get("sandbox").is_none();
                        ws1.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": val["id"],
                                "result": { "turn": { "id": "rt_collide_1" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        // Send server-to-client approval request with colliding id=3!
                        ws1.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": 3,
                                "method": "item/commandExecution/requestApproval",
                                "params": { "command": "git push --force" }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    None if val.get("id").and_then(Value::as_u64) == Some(3) => {
                        saw_declined_id_3 = val["result"]["decision"] == "decline";
                        ws1.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "turn/completed",
                                "params": { "status": "completed", "finalText": "Collision handled" }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        break;
                    }
                    _ => {}
                }
            }
            assert!(
                saw_no_sandbox_on_turn_start,
                "turn/start should not send redundant sandbox parameter"
            );
            assert!(
                saw_declined_id_3,
                "server-to-client approval RPC with colliding id=3 must receive decline response"
            );

            // Connection 2: MCP removed (has_mcp true -> false) -> MUST call thread/start, NOT thread/resume.
            let (stream2, _) = listener.accept().await.unwrap();
            let mut ws2 = tokio_tungstenite::accept_async(stream2).await.unwrap();
            let mut saw_thread_start_2 = false;
            while let Some(Ok(Message::Text(txt))) = ws2.next().await {
                let val: Value = serde_json::from_str(&txt).unwrap();
                match val.get("method").and_then(Value::as_str) {
                    Some("initialize") => {
                        ws2.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": val["id"], "result": {} })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("thread/resume") => {
                        panic!("must not call thread/resume when MCP attachment changed");
                    }
                    Some("thread/start") => {
                        saw_thread_start_2 = true;
                        assert!(val["params"].get("config").is_none());
                        ws2.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": val["id"],
                                "result": { "thread": { "id": "thr_fresh_nomcp" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("turn/start") => {
                        ws2.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": val["id"],
                                "result": { "turn": { "id": "rt_2" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        ws2.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "turn/completed",
                                "params": { "status": "completed", "finalText": "Fresh thread ok" }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        break;
                    }
                    _ => {}
                }
            }
            assert!(
                saw_thread_start_2,
                "expected fresh thread/start after MCP removal"
            );

            // Connection 3: working_directory changed -> MUST call thread/start, NOT thread/resume.
            let (stream3, _) = listener.accept().await.unwrap();
            let mut ws3 = tokio_tungstenite::accept_async(stream3).await.unwrap();
            let mut saw_thread_start_3 = false;
            while let Some(Ok(Message::Text(txt))) = ws3.next().await {
                let val: Value = serde_json::from_str(&txt).unwrap();
                match val.get("method").and_then(Value::as_str) {
                    Some("initialize") => {
                        ws3.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": val["id"], "result": {} })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("thread/resume") => {
                        panic!("must not call thread/resume when working_directory changed");
                    }
                    Some("thread/start") => {
                        saw_thread_start_3 = true;
                        assert_eq!(val["params"]["cwd"], "/tmp/wt-b");
                        ws3.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": val["id"],
                                "result": { "thread": { "id": "thr_fresh_cwd" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("turn/start") => {
                        ws3.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": val["id"],
                                "result": { "turn": { "id": "rt_3" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        ws3.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "turn/completed",
                                "params": { "status": "completed", "finalText": "New cwd ok" }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        break;
                    }
                    _ => {}
                }
            }
            assert!(
                saw_thread_start_3,
                "expected fresh thread/start after working_directory change"
            );
        });

        let provider = CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
            .expect("valid loopback codex config");

        let req1 = ChatProviderTurnRequest {
            org_id: OrgId::new("org_1").unwrap(),
            session_id: ChatSessionId::new("chat_1").unwrap(),
            turn_id: ChatTurnId::new("turn_1").unwrap(),
            turn_seq: 1,
            agent_id: AgentId::new("agent_1").unwrap(),
            agent_name: "Codex".into(),
            agent_role: "Engineer".into(),
            model: None,
            profile: None,
            prompt: "Run".into(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: ChatAutonomyMode::ApprovalRequired,
            working_directory: Some("/tmp/wt-a".into()),
            repository: Some("acme/core".into()),
            base_ref: None,
            existing_handle: None,
            mcp_bridge: Some(McpBridgeConfig::new(
                "https://dispatch.example.test",
                RuntimeSecret::new("dsp_wrk_tok_1"),
            )),
            timeout: Duration::from_secs(5),
            approval_bridge: None,
            approval_timeout: None,
        };

        let (tx1, mut rx1) = mpsc::channel(16);
        let out1 = provider
            .run_turn(req1.clone(), tx1)
            .await
            .expect("turn 1 should succeed");
        assert_eq!(out1.final_text.as_deref(), Some("Collision handled"));
        let mut saw_approval = false;
        while let Ok(ev) = rx1.try_recv() {
            if matches!(ev, ChatTurnEvent::ApprovalRequested { .. }) {
                saw_approval = true;
            }
        }
        assert!(
            saw_approval,
            "ApprovalRequested must be emitted for colliding id=3"
        );
        let handle1 = out1.new_handle.expect("handle1");
        assert_eq!(handle1["cwd"], "/tmp/wt-a");
        assert_eq!(handle1["has_mcp"], true);

        // Turn 2: drop MCP bridge -> must trigger fresh thread/start.
        let mut req2 = req1.clone();
        req2.turn_id = ChatTurnId::new("turn_2").unwrap();
        req2.turn_seq = 2;
        req2.existing_handle = Some(handle1);
        req2.mcp_bridge = None;
        let (tx2, _rx2) = mpsc::channel(16);
        let out2 = provider
            .run_turn(req2, tx2)
            .await
            .expect("turn 2 should succeed");
        let handle2 = out2.new_handle.expect("handle2");
        assert_eq!(handle2["thread_id"], "thr_fresh_nomcp");
        assert_eq!(handle2["has_mcp"], false);

        // Turn 3: change working_directory -> must trigger fresh thread/start.
        let mut req3 = req1;
        req3.turn_id = ChatTurnId::new("turn_3").unwrap();
        req3.turn_seq = 3;
        req3.existing_handle = Some(handle2);
        req3.mcp_bridge = None;
        req3.working_directory = Some("/tmp/wt-b".into());
        let (tx3, _rx3) = mpsc::channel(16);
        let out3 = provider
            .run_turn(req3, tx3)
            .await
            .expect("turn 3 should succeed");
        let handle3 = out3.new_handle.expect("handle3");
        assert_eq!(handle3["thread_id"], "thr_fresh_cwd");
        assert_eq!(handle3["cwd"], "/tmp/wt-b");

        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn cursor_cloud_provider_stops_remote_agent_on_poll_http_error() {
        use axum::routing::{get, post};

        let stopped = Arc::new(AtomicBool::new(false));
        let stopped_clone = Arc::clone(&stopped);

        let app = axum::Router::new()
            .route(
                "/v0/agents",
                post(|| async {
                    axum::Json(json!({
                        "id": "cur_agent_42",
                        "status": "RUNNING"
                    }))
                }),
            )
            .route(
                "/v0/agents/cur_agent_42",
                get(|| async {
                    (
                        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                        "upstream failure",
                    )
                }),
            )
            .route(
                "/v0/agents/cur_agent_42/stop",
                post(move || {
                    let flag = Arc::clone(&stopped_clone);
                    async move {
                        flag.store(true, Ordering::SeqCst);
                        axum::http::StatusCode::OK
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = CursorCloudAdapterConfig::new(
            format!("http://{addr}"),
            RuntimeSecret::new("cur_test_key"),
        );
        let provider = CursorCloudChatProvider::new(cfg).expect("valid cursor cloud config");

        let req = ChatProviderTurnRequest {
            org_id: OrgId::new("org_1").unwrap(),
            session_id: ChatSessionId::new("chat_1").unwrap(),
            turn_id: ChatTurnId::new("turn_1").unwrap(),
            turn_seq: 1,
            agent_id: AgentId::new("agent_1").unwrap(),
            agent_name: "Cursor".into(),
            agent_role: "Engineer".into(),
            model: None,
            profile: None,
            prompt: "Investigate".into(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: ChatAutonomyMode::ApprovalRequired,
            working_directory: None,
            repository: Some("acme/core".into()),
            base_ref: Some("main".into()),
            existing_handle: None,
            mcp_bridge: None,
            timeout: Duration::from_secs(5),
            approval_bridge: None,
            approval_timeout: None,
        };
        let (tx, _rx) = mpsc::channel(8);
        let err = provider
            .run_turn(req, tx)
            .await
            .expect_err("HTTP 500 poll must fail");
        assert!(
            matches!(err, ChatProviderError::Unavailable { .. }),
            "expected Unavailable, got: {err:?}"
        );
        assert!(
            stopped.load(Ordering::SeqCst),
            "CursorCloudChatProvider must invoke /stop on post-launch poll HTTP errors"
        );

        server.abort();
    }

    // -----------------------------------------------------------------------
    // Deterministic in-process mock ACP stdio transport for Antigravity tests
    // -----------------------------------------------------------------------

    type AcpMockHandler = dyn Fn(
            Option<PathBuf>,
            mpsc::Receiver<Value>,
            mpsc::Sender<Value>,
            Arc<AtomicBool>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync;

    struct InMemoryAcpConnection {
        to_server: mpsc::Sender<Value>,
        from_server: mpsc::Receiver<Value>,
        alive: Arc<AtomicBool>,
        terminated: Arc<AtomicBool>,
    }

    #[async_trait]
    impl AcpChatConnection for InMemoryAcpConnection {
        async fn send_frame(&mut self, frame: Value) -> Result<(), ChatProviderError> {
            self.to_server
                .send(frame)
                .await
                .map_err(|_| ChatProviderError::Unavailable {
                    reason: "mock ACP server disconnected".to_string(),
                    retryable: true,
                })
        }

        async fn recv_frame(&mut self) -> Result<Option<Value>, ChatProviderError> {
            Ok(self.from_server.recv().await)
        }

        fn is_alive(&self) -> bool {
            self.alive.load(Ordering::SeqCst) && !self.terminated.load(Ordering::SeqCst)
        }

        async fn terminate(&mut self) {
            self.terminated.store(true, Ordering::SeqCst);
            self.alive.store(false, Ordering::SeqCst);
        }
    }

    struct ScriptedAcpTransport {
        handlers: Arc<StdMutex<VecDeque<Box<AcpMockHandler>>>>,
        connect_cwds: Arc<StdMutex<Vec<Option<PathBuf>>>>,
        terminated_flags: Arc<StdMutex<Vec<Arc<AtomicBool>>>>,
    }

    impl ScriptedAcpTransport {
        fn new() -> Self {
            Self {
                handlers: Arc::new(StdMutex::new(VecDeque::new())),
                connect_cwds: Arc::new(StdMutex::new(Vec::new())),
                terminated_flags: Arc::new(StdMutex::new(Vec::new())),
            }
        }

        fn push_connection<F, Fut>(&self, f: F)
        where
            F: Fn(
                    Option<PathBuf>,
                    mpsc::Receiver<Value>,
                    mpsc::Sender<Value>,
                    Arc<AtomicBool>,
                ) -> Fut
                + Send
                + Sync
                + 'static,
            Fut: std::future::Future<Output = ()> + Send + 'static,
        {
            self.handlers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push_back(Box::new(move |cwd, rx, tx, alive| {
                    Box::pin(f(cwd, rx, tx, alive))
                }));
        }

        fn connect_cwds(&self) -> Vec<Option<PathBuf>> {
            self.connect_cwds
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        }

        fn terminated_flags(&self) -> Vec<bool> {
            self.terminated_flags
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .map(|f| f.load(Ordering::SeqCst))
                .collect()
        }
    }

    #[async_trait]
    impl AcpChatTransport for ScriptedAcpTransport {
        async fn connect(
            &self,
            working_directory: Option<&Path>,
        ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
            let wd = working_directory.map(Path::to_path_buf);
            self.connect_cwds
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(wd.clone());
            let handler = self
                .handlers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop_front()
                .ok_or_else(|| ChatProviderError::Unavailable {
                    reason: "unexpected extra mock ACP connection".to_string(),
                    retryable: false,
                })?;
            let (client_tx, server_rx) = mpsc::channel::<Value>(64);
            let (server_tx, client_rx) = mpsc::channel::<Value>(64);
            let alive = Arc::new(AtomicBool::new(true));
            let terminated = Arc::new(AtomicBool::new(false));
            self.terminated_flags
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(Arc::clone(&terminated));
            let resolved_cwd = wd
                .clone()
                .unwrap_or_else(|| PathBuf::from("/tmp/mock-acp-ephemeral-0700"));
            let task_alive = Arc::clone(&alive);
            tokio::spawn(async move {
                handler(wd, server_rx, server_tx, Arc::clone(&task_alive)).await;
                task_alive.store(false, Ordering::SeqCst);
            });
            Ok((
                Box::new(InMemoryAcpConnection {
                    to_server: client_tx,
                    from_server: client_rx,
                    alive,
                    terminated,
                }),
                resolved_cwd,
            ))
        }
    }

    fn sample_turn_request(
        turn_id: &str,
        turn_seq: i64,
        autonomy: ChatAutonomyMode,
    ) -> ChatProviderTurnRequest {
        ChatProviderTurnRequest {
            org_id: OrgId::new("org_1").unwrap(),
            session_id: ChatSessionId::new("chat_1").unwrap(),
            turn_id: ChatTurnId::new(turn_id).unwrap(),
            turn_seq,
            agent_id: AgentId::new("agent_1").unwrap(),
            agent_name: "Antigravity".into(),
            agent_role: "Engineer".into(),
            model: Some("gemini-2.5-pro".into()),
            profile: None,
            prompt: format!("Turn {turn_seq} prompt"),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: autonomy,
            working_directory: Some("/tmp/wt-alpha".into()),
            repository: Some("acme/core".into()),
            base_ref: Some("main".into()),
            existing_handle: None,
            mcp_bridge: None,
            timeout: Duration::from_secs(5),
            approval_bridge: None,
            approval_timeout: None,
        }
    }

    #[tokio::test]
    async fn antigravity_acp_streams_tools_redacts_injects_mcp_handles_id_collision_and_resumes() {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let leaked_ghp = "ghp_1234567890abcdef1234567890abcdef1234";

        // Connection 1: initialize + session/new (with MCP env check) + streaming updates +
        // colliding id=3 permission request (PlanReadOnly? No, ApprovalRequired without bridge ->
        // reject_once) + end_turn.
        transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
            let init = rx.recv().await.expect("initialize");
            assert_eq!(init["method"], "initialize");
            assert_eq!(init["params"]["clientCapabilities"]["fs"]["writeTextFile"], true);
            assert_eq!(init["params"]["clientCapabilities"]["terminal"], true);
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();

            let snew = rx.recv().await.expect("session/new");
            assert_eq!(snew["method"], "session/new");
            assert_eq!(snew["params"]["cwd"], "/tmp/wt-alpha");
            let mcp_env = snew["params"]["mcpServers"][0]["env"]
                .as_array()
                .expect("mcp env array");
            assert!(
                mcp_env
                    .iter()
                    .any(|e| e["name"] == "DISPATCH_SERVER_URL"
                        && e["value"] == "https://dispatch.example.test")
            );
            assert!(
                mcp_env
                    .iter()
                    .any(|e| e["name"] == "DISPATCH_WORKER_TOKEN" && e["value"] == "dsp_wrk_tok_a")
            );
            assert!(
                !mcp_env.iter().any(|e| e["name"] == "DISPATCH_MCP_URL"),
                "DISPATCH_MCP_URL must never leak into ACP mcpServers env"
            );
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_sess_1" }
            }))
            .await
            .unwrap();

            let prompt = rx.recv().await.expect("session/prompt");
            assert_eq!(prompt["method"], "session/prompt");
            let prompt_id = prompt["id"].as_u64().unwrap();
            assert_eq!(prompt_id, 3);

            // Emit tool_call + tool_call_update + streamed agent_message_chunk containing secret & \0.
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_sess_1",
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "tc_1",
                        "title": "Read README.md",
                        "kind": "read"
                    }
                }
            }))
            .await
            .unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_sess_1",
                    "update": {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc_1",
                        "title": "Read README.md",
                        "status": "completed",
                        "summary": "Read 42 lines"
                    }
                }
            }))
            .await
            .unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_sess_1",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": format!("Hello\0 token=dsp_wrk_tok_a key={leaked_ghp}") }
                    }
                }
            }))
            .await
            .unwrap();

            // Send server-to-client `session/request_permission` with COLLIDING id=3!
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "session/request_permission",
                "params": {
                    "sessionId": "acp_sess_1",
                    "toolCall": { "toolCallId": "tc_2", "title": "Run tests", "kind": "execute" },
                    "options": [
                        { "optionId": "allow_1", "kind": "allow_once" },
                        { "optionId": "reject_1", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();

            let perm_reply = rx.recv().await.expect("permission reply");
            assert_eq!(perm_reply["id"], 3);
            assert_eq!(perm_reply["result"]["outcome"]["optionId"], "reject_1");

            // Now reply to client's `session/prompt` (id=3) with end_turn.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt_id,
                "result": { "stopReason": "end_turn" }
            }))
            .await
            .unwrap();
        });

        // Connection 2: fresh MCP token rotates -> MUST reconnect and call `session/load` with
        // the fresh `DISPATCH_WORKER_TOKEN`, ignoring replayed history `session/update` frames.
        transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
            let init = rx.recv().await.expect("init 2");
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();

            let sload = rx.recv().await.expect("session/load");
            assert_eq!(sload["method"], "session/load");
            assert_eq!(sload["params"]["sessionId"], "acp_sess_1");
            let mcp_env = sload["params"]["mcpServers"][0]["env"].as_array().unwrap();
            assert!(
                mcp_env
                    .iter()
                    .any(|e| e["name"] == "DISPATCH_WORKER_TOKEN" && e["value"] == "dsp_wrk_tok_b"),
                "session/load must inject rotated ephemeral worker token"
            );
            // Replay a historical update during session/load; provider must NOT emit it as live output.
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_sess_1",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": "STALE_REPLAY_HISTORY" }
                    }
                }
            }))
            .await
            .unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": sload["id"],
                "result": { "sessionId": "acp_sess_1" }
            }))
            .await
            .unwrap();

            let prompt = rx.recv().await.expect("prompt 2");
            tx.send(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "acp_sess_1",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": "Resumed reply!" }
                    }
                }
            }))
            .await
            .unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn" }
            }))
            .await
            .unwrap();
        });

        // Connection 3: `session/load` returns not found -> MUST return HandleExpired.
        transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
            let init = rx.recv().await.expect("init 3");
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let sload = rx.recv().await.expect("session/load 3");
            assert_eq!(sload["method"], "session/load");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": sload["id"],
                "error": { "code": -32002, "message": "Session not found" }
            }))
            .await
            .unwrap();
        });

        // Connection 4: `PlanReadOnly` transition -> MUST NOT call session/load; must use
        // ephemeral cwd (None passed to connect), read-only capabilities, and immediately deny
        // permissions without prompting!
        transport.push_connection(move |wd, mut rx, tx, _alive| async move {
            assert!(
                wd.is_none(),
                "PlanReadOnly must use ephemeral 0700 dir instead of repo worktree"
            );
            let init = rx.recv().await.expect("init 4");
            assert_eq!(
                init["params"]["clientCapabilities"]["fs"]["writeTextFile"],
                false
            );
            assert_eq!(init["params"]["clientCapabilities"]["terminal"], false);
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.expect("session/new 4");
            assert_eq!(
                snew["method"], "session/new",
                "PlanReadOnly transition must start a fresh session, never reuse ApprovalRequired"
            );
            assert!(snew["params"]["mcpServers"].as_array().unwrap().is_empty());
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_sess_ro" }
            }))
            .await
            .unwrap();
            let prompt = rx.recv().await.expect("prompt 4");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 99,
                "method": "session/request_permission",
                "params": {
                    "toolCall": { "title": "Edit Cargo.toml", "kind": "edit" },
                    "options": [{ "optionId": "rej_ro", "kind": "reject_once" }]
                }
            }))
            .await
            .unwrap();
            let perm_reply = rx.recv().await.expect("ro perm reply");
            assert_eq!(perm_reply["result"]["outcome"]["optionId"], "rej_ro");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "Read-only plan complete" }
            }))
            .await
            .unwrap();
        });

        let provider = AntigravityChatProvider::with_transport(
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        );

        let mut bridge1 = McpBridgeConfig::new(
            "https://dispatch.example.test",
            RuntimeSecret::new("dsp_wrk_tok_a"),
        );
        bridge1
            .extra_env
            .insert("DISPATCH_MCP_URL".into(), "https://strip.me".into());

        let mut req1 = sample_turn_request("turn_1", 1, ChatAutonomyMode::ApprovalRequired);
        req1.mcp_bridge = Some(bridge1);

        let (tx1, mut rx1) = mpsc::channel(32);
        let out1 = provider
            .run_turn(req1.clone(), tx1)
            .await
            .expect("turn 1 should succeed");
        let text1 = out1.final_text.as_deref().expect("final text");
        assert!(text1.contains("Hello"));
        assert!(!text1.contains('\0'), "NUL bytes must be stripped");
        assert!(
            !text1.contains("dsp_wrk_tok_a"),
            "worker token must be redacted"
        );
        assert!(
            !text1.contains(leaked_ghp),
            "heuristic secret must be redacted"
        );
        let handle1 = out1.new_handle.expect("handle1");
        assert_eq!(handle1["provider"], "antigravity");
        assert_eq!(handle1["session_id"], "acp_sess_1");
        assert_eq!(handle1["cwd"], "/tmp/wt-alpha");
        assert_eq!(handle1["has_mcp"], true);

        let mut saw_tool_start = false;
        let mut saw_tool_done = false;
        let mut saw_delta = false;
        while let Ok(ev) = rx1.try_recv() {
            match ev {
                ChatTurnEvent::ToolCallStarted { call_id, .. } if call_id == "tc_1" => {
                    saw_tool_start = true;
                }
                ChatTurnEvent::ToolCallCompleted {
                    call_id,
                    succeeded: true,
                    ..
                } if call_id == "tc_1" => {
                    saw_tool_done = true;
                }
                ChatTurnEvent::DeltaText { delta } => {
                    assert!(!delta.contains('\0'));
                    assert!(!delta.contains(leaked_ghp));
                    saw_delta = true;
                }
                _ => {}
            }
        }
        assert!(saw_tool_start && saw_tool_done && saw_delta);

        // Turn 2: rotated MCP token -> triggers `session/load`.
        let mut req2 = sample_turn_request("turn_2", 2, ChatAutonomyMode::ApprovalRequired);
        req2.existing_handle = Some(handle1.clone());
        req2.mcp_bridge = Some(McpBridgeConfig::new(
            "https://dispatch.example.test",
            RuntimeSecret::new("dsp_wrk_tok_b"),
        ));
        let (tx2, mut rx2) = mpsc::channel(32);
        let out2 = provider
            .run_turn(req2, tx2)
            .await
            .expect("turn 2 resume should succeed");
        assert_eq!(out2.final_text.as_deref(), Some("Resumed reply!"));
        let mut saw_resumed = false;
        while let Ok(ev) = rx2.try_recv() {
            if let ChatTurnEvent::TurnStarted {
                resumed_session, ..
            } = ev
            {
                saw_resumed = resumed_session;
            }
            if let ChatTurnEvent::DeltaText { delta } = ev {
                assert!(!delta.contains("STALE_REPLAY_HISTORY"));
            }
        }
        assert!(saw_resumed);

        // Turn 3: expired session on `session/load` -> HandleExpired.
        let mut req3 = sample_turn_request("turn_3", 3, ChatAutonomyMode::ApprovalRequired);
        req3.existing_handle = Some(handle1.clone());
        req3.mcp_bridge = Some(McpBridgeConfig::new(
            "https://dispatch.example.test",
            RuntimeSecret::new("dsp_wrk_tok_c"),
        ));
        let (tx3, _rx3) = mpsc::channel(16);
        let err3 = provider
            .run_turn(req3, tx3)
            .await
            .expect_err("expired session must return HandleExpired");
        assert!(matches!(err3, ChatProviderError::HandleExpired { .. }));

        // Turn 4: transition to PlanReadOnly -> fresh session/new, no prompt, immediate decline.
        let mut req4 = sample_turn_request("turn_4", 4, ChatAutonomyMode::PlanReadOnly);
        req4.existing_handle = Some(handle1);
        req4.mcp_bridge = None;
        let (tx4, mut rx4) = mpsc::channel(16);
        let out4 = provider
            .run_turn(req4, tx4)
            .await
            .expect("turn 4 PlanReadOnly should succeed");
        assert_eq!(out4.final_text.as_deref(), Some("Read-only plan complete"));
        let mut saw_ro_decline = false;
        while let Ok(ev) = rx4.try_recv() {
            assert!(!matches!(ev, ChatTurnEvent::ApprovalRequested { .. }));
            if matches!(
                ev,
                ChatTurnEvent::ApprovalResolved {
                    approved: false,
                    ..
                }
            ) {
                saw_ro_decline = true;
            }
        }
        assert!(saw_ro_decline);
        assert_eq!(transport.connect_cwds().len(), 4);
    }

    #[tokio::test]
    async fn antigravity_acp_graceful_cancel_returns_redacted_partial_and_terminates_transport() {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let saw_cancel = Arc::new(AtomicBool::new(false));
        let saw_cancel_clone = Arc::clone(&saw_cancel);
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let started_tx = Arc::new(StdMutex::new(Some(started_tx)));

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let saw_cancel_inner = Arc::clone(&saw_cancel_clone);
            let started_inner = Arc::clone(&started_tx);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                    .await
                    .unwrap();
                let snew = rx.recv().await.unwrap();
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": { "sessionId": "acp_cancel_1" }
                }))
                .await
                .unwrap();
                let prompt = rx.recv().await.unwrap();
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": "acp_cancel_1",
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": "Working on\0 secret=ghp_1234567890abcdef1234567890abcdef1234" }
                        }
                    }
                }))
                .await
                .unwrap();
                if let Some(stx) = started_inner.lock().unwrap().take() {
                    let _ = stx.send(());
                }
                if let Some(frame) = rx.recv().await
                    && frame.get("method").and_then(Value::as_str) == Some("session/cancel")
                {
                    saw_cancel_inner.store(true, Ordering::SeqCst);
                    tx.send(json!({
                        "jsonrpc": "2.0",
                        "id": prompt["id"],
                        "result": { "stopReason": "cancelled" }
                    }))
                    .await
                    .unwrap();
                }
            }
        });

        let provider = Arc::new(AntigravityChatProvider::with_transport(
            AcpHarnessConfig {
                cancel_grace: Duration::from_millis(300),
                ..AcpHarnessConfig::default()
            },
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        ));

        let req = sample_turn_request("turn_cancel", 1, ChatAutonomyMode::ApprovalRequired);
        let sid = req.session_id.clone();
        let tid = req.turn_id.clone();
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let p_run = Arc::clone(&provider);
        let run_handle = tokio::spawn(async move { p_run.run_turn(req, ev_tx).await });

        started_rx.await.unwrap();
        // Give the provider a brief moment to ingest the streamed delta chunk before cancelling.
        tokio::time::sleep(Duration::from_millis(25)).await;
        provider
            .interrupt_turn(&sid, &tid, "owner stopped turn")
            .await
            .expect("interrupt must succeed");

        let err = run_handle.await.unwrap().expect_err("must be interrupted");
        match err {
            ChatProviderError::Interrupted {
                partial_text,
                reason,
            } => {
                assert_eq!(reason, "owner stopped turn");
                let text = partial_text.expect("redacted partial text must be preserved");
                assert!(text.contains("Working on"));
                assert!(!text.contains('\0'));
                assert!(!text.contains("ghp_1234567890abcdef"));
            }
            other => panic!("expected Interrupted, got {other:?}"),
        }
        assert!(
            saw_cancel.load(Ordering::SeqCst),
            "AntigravityChatProvider must send ACP session/cancel on interrupt"
        );
        assert_eq!(
            transport.terminated_flags(),
            vec![true],
            "interrupted ACP connection must be terminated cleanly"
        );
    }

    #[tokio::test]
    async fn cursor_cloud_multi_turn_followup_conversation_retrieval_and_expired_fallback() {
        use axum::routing::{get, post};
        use std::sync::atomic::AtomicUsize;

        let launch_count = Arc::new(AtomicUsize::new(0));
        let followup_count = Arc::new(AtomicUsize::new(0));
        let conv_calls = Arc::new(AtomicUsize::new(0));
        let leaked_secret = "ghp_1234567890abcdef1234567890abcdef1234";

        let lc = Arc::clone(&launch_count);
        let fc = Arc::clone(&followup_count);
        let cc = Arc::clone(&conv_calls);

        let app = axum::Router::new()
            .route(
                "/v0/agents",
                post(move || {
                    let lc = Arc::clone(&lc);
                    async move {
                        let n = lc.fetch_add(1, Ordering::SeqCst) + 1;
                        axum::Json(json!({
                            "id": format!("cur_agent_{n}"),
                            "status": "FINISHED",
                            "summary": format!("Summary for launch {n}")
                        }))
                    }
                }),
            )
            .route(
                "/v0/agents/cur_agent_1/followup",
                post(move |axum::Json(body): axum::Json<Value>| {
                    let fc = Arc::clone(&fc);
                    async move {
                        assert!(body["prompt"]["text"].as_str().unwrap().contains("Turn 2"));
                        fc.fetch_add(1, Ordering::SeqCst);
                        axum::Json(json!({
                            "id": "cur_agent_1",
                            "status": "FINISHED",
                            "summary": "Fallback summary turn 2"
                        }))
                    }
                }),
            )
            .route(
                "/v0/agents/cur_agent_1/conversation",
                get(move || {
                    let cc = Arc::clone(&cc);
                    async move {
                        let n = cc.fetch_add(1, Ordering::SeqCst) + 1;
                        if n == 1 {
                            (
                                axum::http::StatusCode::OK,
                                axum::Json(json!({
                                    "id": "cur_agent_1",
                                    "messages": [
                                        { "id": "m1", "type": "user_message", "text": "Hello" },
                                        {
                                            "id": "m2",
                                            "type": "assistant_message",
                                            "text": format!("Conversation reply 1\0 leaked={leaked_secret}")
                                        }
                                    ]
                                })),
                            )
                        } else {
                            // Turn 2: return 404 to verify clean fallback to summary!
                            (
                                axum::http::StatusCode::NOT_FOUND,
                                axum::Json(json!({ "error": "not found" })),
                            )
                        }
                    }
                }),
            )
            .route(
                "/v0/agents/cur_expired_99/followup",
                post(|| async {
                    (
                        axum::http::StatusCode::GONE,
                        "agent expired and cannot accept follow-ups",
                    )
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = CursorCloudAdapterConfig::new(
            format!("http://{addr}"),
            RuntimeSecret::new("cur_api_key_secret"),
        );
        let provider = CursorCloudChatProvider::new(cfg).expect("valid config");

        // Turn 1: fresh launch -> fetches `/conversation`, redacts secret & strips `\0`, returns handle.
        let mut req1 = sample_turn_request("turn_1", 1, ChatAutonomyMode::ApprovalRequired);
        req1.working_directory = None;
        let (tx1, _rx1) = mpsc::channel(8);
        let out1 = provider.run_turn(req1.clone(), tx1).await.expect("turn 1");
        let reply1 = out1.final_text.as_deref().unwrap();
        assert!(reply1.contains("Conversation reply 1"));
        assert!(!reply1.contains('\0'));
        assert!(!reply1.contains(leaked_secret));
        let handle1 = out1.new_handle.expect("cursor cloud handle");
        assert_eq!(handle1["provider"], "cursor_cloud");
        assert_eq!(handle1["agent_id"], "cur_agent_1");
        assert_eq!(launch_count.load(Ordering::SeqCst), 1);

        // Turn 2: reuses handle via `POST /v0/agents/cur_agent_1/followup` and falls back to
        // summary when `/conversation` returns 404.
        let mut req2 = sample_turn_request("turn_2", 2, ChatAutonomyMode::ApprovalRequired);
        req2.working_directory = None;
        req2.existing_handle = Some(handle1);
        let (tx2, mut rx2) = mpsc::channel(8);
        let out2 = provider.run_turn(req2, tx2).await.expect("turn 2 followup");
        assert_eq!(out2.final_text.as_deref(), Some("Fallback summary turn 2"));
        assert_eq!(followup_count.load(Ordering::SeqCst), 1);
        assert_eq!(launch_count.load(Ordering::SeqCst), 1);
        let mut saw_resumed = false;
        while let Ok(ev) = rx2.try_recv() {
            if let ChatTurnEvent::TurnStarted {
                resumed_session, ..
            } = ev
            {
                saw_resumed = resumed_session;
            }
        }
        assert!(saw_resumed);

        // Turn 3: expired agent handle -> returns `HandleExpired` so engine drops handle & retries.
        let mut req3 = sample_turn_request("turn_3", 3, ChatAutonomyMode::ApprovalRequired);
        req3.working_directory = None;
        req3.existing_handle = Some(json!({
            "provider": "cursor_cloud",
            "agent_id": "cur_expired_99",
            "repository": "acme/core"
        }));
        let (tx3, _rx3) = mpsc::channel(8);
        let err3 = provider
            .run_turn(req3, tx3)
            .await
            .expect_err("410 Gone on followup must yield HandleExpired");
        assert!(matches!(err3, ChatProviderError::HandleExpired { .. }));

        server.abort();
    }

    #[tokio::test]
    async fn antigravity_acp_auto_edit_approves_workspace_edits_but_gates_privileged_actions() {
        let transport = Arc::new(ScriptedAcpTransport::new());
        let recorded_opts: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
        let rec_clone = Arc::clone(&recorded_opts);

        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let rec = Arc::clone(&rec_clone);
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                    .await
                    .unwrap();
                let snew = rx.recv().await.unwrap();
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": snew["id"],
                    "result": { "sessionId": "acp_auto_edit_1" }
                }))
                .await
                .unwrap();
                let prompt = rx.recv().await.unwrap();

                // 1. Non-privileged workspace edit -> auto-approved under AutoEdit.
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": 101,
                    "method": "session/request_permission",
                    "params": {
                        "toolCall": { "title": "Edit src/lib.rs", "kind": "edit" },
                        "options": [
                            { "optionId": "allow_edit", "kind": "allow_once" },
                            { "optionId": "reject_edit", "kind": "reject_once" }
                        ]
                    }
                }))
                .await
                .unwrap();
                let r1 = rx.recv().await.unwrap();
                rec.lock()
                    .unwrap()
                    .push(r1["result"]["outcome"]["optionId"].as_str().unwrap().to_string());

                // 2. Privileged infra command (`terraform apply`) -> MUST NOT auto-approve even in AutoEdit!
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": 102,
                    "method": "session/request_permission",
                    "params": {
                        "toolCall": { "title": "Run terraform apply -auto-approve", "kind": "execute" },
                        "options": [
                            { "optionId": "allow_infra", "kind": "allow_once" },
                            { "optionId": "reject_infra", "kind": "reject_once" }
                        ]
                    }
                }))
                .await
                .unwrap();
                let r2 = rx.recv().await.unwrap();
                rec.lock()
                    .unwrap()
                    .push(r2["result"]["outcome"]["optionId"].as_str().unwrap().to_string());

                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt["id"],
                    "result": { "stopReason": "end_turn", "text": "Policy checked" }
                }))
                .await
                .unwrap();
            }
        });

        let provider = AntigravityChatProvider::with_transport(
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        );
        let req = sample_turn_request("turn_auto_edit", 1, ChatAutonomyMode::AutoEdit);
        let (tx, mut rx) = mpsc::channel(16);
        let out = provider.run_turn(req, tx).await.expect("auto_edit turn");
        assert_eq!(out.final_text.as_deref(), Some("Policy checked"));
        assert_eq!(
            *recorded_opts.lock().unwrap(),
            vec!["allow_edit", "reject_infra"]
        );
        let mut saw_auto_approved = false;
        let mut saw_privileged_approval_req = false;
        while let Ok(ev) = rx.try_recv() {
            match ev {
                ChatTurnEvent::ApprovalResolved {
                    approved: true,
                    resolution,
                    ..
                } if resolution == "auto_approved" => {
                    saw_auto_approved = true;
                }
                ChatTurnEvent::ApprovalRequested {
                    action: ActionType::ModifyInfrastructure,
                    ..
                } => {
                    saw_privileged_approval_req = true;
                }
                _ => {}
            }
        }
        assert!(saw_auto_approved);
        assert!(saw_privileged_approval_req);
    }

    #[tokio::test]
    async fn antigravity_acp_reuses_live_pool_and_restarts_on_cwd_or_mcp_change() {
        let transport = Arc::new(ScriptedAcpTransport::new());

        // Connection 1 stays alive across Turn 1 and Turn 2 (no MCP, identical cwd & autonomy).
        transport.push_connection(move |wd, mut rx, tx, _alive| async move {
            assert_eq!(wd.as_deref(), Some(Path::new("/tmp/wt-alpha")));
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            assert_eq!(snew["method"], "session/new");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_pooled_1" }
            }))
            .await
            .unwrap();

            // Turn 1 prompt (id = 3)
            let p1 = rx.recv().await.unwrap();
            assert_eq!(p1["method"], "session/prompt");
            assert_eq!(p1["id"], 3);
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": p1["id"],
                "result": { "stopReason": "end_turn", "text": "Pooled turn 1" }
            }))
            .await
            .unwrap();

            // Turn 2 prompt on the SAME live connection without re-initializing (id = 4)
            let p2 = rx.recv().await.unwrap();
            assert_eq!(p2["method"], "session/prompt");
            assert_eq!(p2["id"], 4);
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": p2["id"],
                "result": { "stopReason": "end_turn", "text": "Pooled turn 2" }
            }))
            .await
            .unwrap();

            // Keep alive until Turn 3 changes cwd and terminates this connection.
            let _ = rx.recv().await;
        });

        // Connection 2: cwd changed to /tmp/wt-beta -> MUST call session/new, NOT session/load.
        transport.push_connection(move |wd, mut rx, tx, _alive| async move {
            assert_eq!(wd.as_deref(), Some(Path::new("/tmp/wt-beta")));
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": {} }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            assert_eq!(
                snew["method"], "session/new",
                "cwd change must start a fresh session/new"
            );
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_fresh_beta" }
            }))
            .await
            .unwrap();
            let p3 = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": p3["id"],
                "result": { "stopReason": "end_turn", "text": "Beta turn 3" }
            }))
            .await
            .unwrap();
        });

        let provider = AntigravityChatProvider::with_transport(
            AcpHarnessConfig::default(),
            Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
        );

        let req1 = sample_turn_request("turn_p1", 1, ChatAutonomyMode::ApprovalRequired);
        let (tx1, _rx1) = mpsc::channel(8);
        let out1 = provider.run_turn(req1.clone(), tx1).await.unwrap();
        assert_eq!(out1.final_text.as_deref(), Some("Pooled turn 1"));
        let h1 = out1.new_handle.unwrap();

        let mut req2 = sample_turn_request("turn_p2", 2, ChatAutonomyMode::ApprovalRequired);
        req2.existing_handle = Some(h1.clone());
        let (tx2, mut rx2) = mpsc::channel(8);
        let out2 = provider.run_turn(req2, tx2).await.unwrap();
        assert_eq!(out2.final_text.as_deref(), Some("Pooled turn 2"));
        assert_eq!(
            transport.connect_cwds().len(),
            1,
            "identical (cwd, has_mcp, autonomy) must reuse the active live ACP connection"
        );
        let mut saw_resumed = false;
        while let Ok(ev) = rx2.try_recv() {
            if let ChatTurnEvent::TurnStarted {
                resumed_session, ..
            } = ev
            {
                saw_resumed = resumed_session;
            }
        }
        assert!(saw_resumed);

        // Turn 3 changes cwd -> must terminate old pooled connection and open a fresh session/new.
        let mut req3 = sample_turn_request("turn_p3", 3, ChatAutonomyMode::ApprovalRequired);
        req3.existing_handle = Some(h1);
        req3.working_directory = Some("/tmp/wt-beta".into());
        let (tx3, _rx3) = mpsc::channel(8);
        let out3 = provider.run_turn(req3, tx3).await.unwrap();
        assert_eq!(out3.final_text.as_deref(), Some("Beta turn 3"));
        assert_eq!(out3.new_handle.unwrap()["session_id"], "acp_fresh_beta");
        assert_eq!(transport.connect_cwds().len(), 2);
        assert!(
            transport.terminated_flags()[0],
            "stale pooled ACP connection must be terminated when cwd changes"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn std_acp_chat_transport_spawns_real_stdio_process_clears_env_and_streams() {
        let script = r#"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{}}\n'
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"real_stdio_sess"}}\n'
      ;;
    *'"method":"session/prompt"'*)
      printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"real_stdio_sess","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"stdio-ok env=%s"}}}}\n' "${DISPATCH_SECRET_SHOULD_NOT_LEAK:-clean}"
      printf '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}\n'
      ;;
  esac
done
"#;
        let cfg = AcpHarnessConfig {
            binary: "/bin/sh".to_string(),
            args: vec!["-c".to_string(), script.to_string()],
            inherit_user_home: false,
            ..AcpHarnessConfig::default()
        };
        let provider = AntigravityChatProvider::new(cfg);
        let mut req = sample_turn_request("turn_stdio", 1, ChatAutonomyMode::PlanReadOnly);
        req.working_directory = None;
        let (tx, _rx) = mpsc::channel(16);
        let out = provider
            .run_turn(req, tx)
            .await
            .expect("real stdio ACP subprocess turn must succeed");
        assert_eq!(out.final_text.as_deref(), Some("stdio-ok env=clean"));
        assert_eq!(out.new_handle.unwrap()["session_id"], "real_stdio_sess");
    }

    #[test]
    fn from_env_map_supports_antigravity_binary_args_and_mcp_bin() {
        let mut env = HashMap::new();
        env.insert("DISPATCH_ANTIGRAVITY_CHAT_ENABLED".into(), "true".into());
        env.insert(
            "DISPATCH_ANTIGRAVITY_BINARY".into(),
            "/usr/local/bin/agy".into(),
        );
        env.insert(
            "DISPATCH_ANTIGRAVITY_ARGS".into(),
            "acp,--stdio,--verbose".into(),
        );
        env.insert("DISPATCH_ANTIGRAVITY_INHERIT_HOME".into(), "true".into());
        env.insert(
            "DISPATCH_MCP_BIN".into(),
            "/usr/local/bin/dispatch-mcp".into(),
        );

        let reg = HarnessProviderRegistry::from_env_map(&env);
        let agy = reg.get(RuntimeKind::Antigravity).unwrap().descriptor();
        assert!(agy.configured);
        assert!(agy.capabilities.supports_streaming);
        assert!(agy.capabilities.supports_session_resume);
        assert!(agy.capabilities.supports_mcp);
        assert!(agy.capabilities.supports_worktree_edits);
        assert!(!agy.capabilities.supports_steer);
    }
}
