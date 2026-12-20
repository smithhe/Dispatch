//! Capability-declaring multi-harness chat provider abstraction and first-class runtime
//! implementations (`Codex`, `CursorCloud`, `Antigravity`, plus deterministic `MockHarnessProvider`).
//!
//! Designed so additional chat harnesses (e.g. Claude Code, OpenCode, etc.) can be added as
//! standalone adapter modules implementing [`HarnessProvider`] without modifying turn orchestration.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{
    ActionType, AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnEventKind, ChatTurnId,
    DecisionCardId, OrgId, RuntimeKind,
};
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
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
use crate::writing::harness::{WritingHarnessError, run_acp_prompt_blocking};

use super::codex::CodexAdapterConfig;
use super::cursor_cloud::{CursorCloudAdapterConfig, normalize_cursor_repository};
use super::types::{McpBridgeConfig, RuntimeSecret};
use super::{
    build_secure_http_client, build_session_url, read_bounded_http_body,
    read_redacted_error_snippet, redact_secrets,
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
            let binary = non_empty_env(env, "DISPATCH_ANTIGRAVITY_ACP_BIN")
                .or_else(|| non_empty_env(env, "DISPATCH_AI_CHAT_ACP_BIN"))
                .unwrap_or(DEFAULT_ACP_BINARY)
                .to_string();
            let args = match env
                .get("DISPATCH_ANTIGRAVITY_ACP_ARGS")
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
            reg.register(Arc::new(AntigravityChatProvider::new(cfg)));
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

// ---------------------------------------------------------------------------
// 1. Antigravity ACP Chat Provider
// ---------------------------------------------------------------------------

type ActiveTurnKey = (ChatSessionId, ChatTurnId);
type ActiveCancelFlags = Arc<StdMutex<HashMap<ActiveTurnKey, Arc<AtomicBool>>>>;
type ActiveCodexControls =
    Arc<StdMutex<HashMap<ActiveTurnKey, mpsc::UnboundedSender<CodexControlCmd>>>>;
type ActiveWatchCancels = Arc<StdMutex<HashMap<ActiveTurnKey, watch::Sender<bool>>>>;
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

struct AntigravityCancelGuard {
    map: ActiveCancelFlags,
    key: ActiveTurnKey,
    cancel_flag: Arc<AtomicBool>,
    completed_cleanly: bool,
}

impl Drop for AntigravityCancelGuard {
    fn drop(&mut self) {
        if !self.completed_cleanly {
            self.cancel_flag.store(true, Ordering::SeqCst);
        }
        let mut guard = self.map.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&self.key);
    }
}

/// First-class Antigravity ACP chat harness provider backed by sandboxed ACP stdio execution.
pub struct AntigravityChatProvider {
    config: Option<AcpHarnessConfig>,
    models: Vec<String>,
    active_cancels: ActiveCancelFlags,
}

impl fmt::Debug for AntigravityChatProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AntigravityChatProvider")
            .field("configured", &self.config.is_some())
            .field("models", &self.models)
            .finish()
    }
}

impl AntigravityChatProvider {
    pub fn unconfigured() -> Self {
        Self {
            config: None,
            models: vec!["gemini-2.5-pro".to_string(), "gemini-2.5-flash".to_string()],
            active_cancels: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    pub fn new(config: AcpHarnessConfig) -> Self {
        Self {
            config: Some(config),
            models: vec!["gemini-2.5-pro".to_string(), "gemini-2.5-flash".to_string()],
            active_cancels: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    /// Honest capabilities reflecting the current blocking sandboxed ACP prompt execution path.
    pub const CAPABILITIES: HarnessCapabilities = HarnessCapabilities {
        supports_streaming: false,
        supports_session_resume: false,
        supports_mcp: false,
        supports_steer: false,
        supports_interrupt: true,
        supports_worktree_edits: false,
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
        let Some(config) = self.config.clone() else {
            return Err(ChatProviderError::Unconfigured);
        };

        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: RuntimeKind::Antigravity,
                model: req.model.clone(),
                resumed_session: false,
            })
            .await;

        let cancel_flag = Arc::new(AtomicBool::new(false));
        let key = (req.session_id.clone(), req.turn_id.clone());
        {
            let mut map = self
                .active_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.insert(key.clone(), Arc::clone(&cancel_flag));
        }
        let mut cancel_guard = AntigravityCancelGuard {
            map: Arc::clone(&self.active_cancels),
            key,
            cancel_flag: Arc::clone(&cancel_flag),
            completed_cleanly: false,
        };

        let assembled = build_harness_prompt(&req);
        let timeout_dur = req.timeout;
        let worker_cancel = Arc::clone(&cancel_flag);
        let result = tokio::task::spawn_blocking(move || {
            run_acp_prompt_blocking(
                &config,
                "dispatch-chat-antigravity",
                &assembled,
                timeout_dur,
                &worker_cancel,
            )
        })
        .await;

        cancel_guard.completed_cleanly = true;
        drop(cancel_guard);

        let was_cancelled = cancel_flag.load(Ordering::SeqCst);
        let acp_result = result.map_err(|_| ChatProviderError::Unavailable {
            reason: "antigravity chat worker panicked".to_string(),
            retryable: true,
        })?;

        match acp_result {
            Ok(resp) => {
                let redacted_text = String::from_utf8_lossy(
                    &Redactor::new()
                        .redact_str(&resp.refined_text)
                        .redacted_bytes,
                )
                .into_owned();
                if was_cancelled {
                    return Err(ChatProviderError::Interrupted {
                        partial_text: (!redacted_text.trim().is_empty()).then_some(redacted_text),
                        reason: "interrupted by owner".to_string(),
                    });
                }
                let _ = event_tx
                    .send(ChatTurnEvent::DeltaText {
                        delta: redacted_text.clone(),
                    })
                    .await;
                Ok(ChatProviderTurnOutput {
                    new_handle: None,
                    final_text: Some(redacted_text),
                    model: resp.model.or(req.model),
                    interrupted: false,
                })
            }
            Err(WritingHarnessError::Cancelled) => Err(ChatProviderError::Interrupted {
                partial_text: None,
                reason: "interrupted by owner".to_string(),
            }),
            Err(WritingHarnessError::Unconfigured) => Err(ChatProviderError::Unconfigured),
            Err(WritingHarnessError::Timeout { .. }) => Err(ChatProviderError::Unavailable {
                reason: "antigravity ACP turn timed out".to_string(),
                retryable: true,
            }),
            Err(other) => {
                let redacted = Redactor::new().redact_str(&other.to_string());
                let safe = redacted
                    .redacted_str()
                    .map(str::to_string)
                    .unwrap_or_else(|_| "antigravity ACP error".to_string());
                Err(ChatProviderError::Unavailable {
                    reason: safe,
                    retryable: true,
                })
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
        _reason: &str,
    ) -> Result<(), ChatProviderError> {
        let map = self
            .active_cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(flag) = map.get(&(session_id.clone(), turn_id.clone())) else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        flag.store(true, Ordering::SeqCst);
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
                                // Fail closed on approval requests: emit `ApprovalRequested` to
                                // surface a Decision Card and decline the live RPC so the runtime
                                // never hangs or executes an unapproved action.
                                if let Some(rpc_req_id) = val.get("id") {
                                    let lower_method = method.to_ascii_lowercase();
                                    if lower_method.contains("approval") {
                                        let summary = params
                                            .get("reason")
                                            .or_else(|| params.get("command"))
                                            .or_else(|| params.get("summary"))
                                            .and_then(Value::as_str)
                                            .map(|s| redact_secrets(s, &secret_refs))
                                            .unwrap_or_else(|| {
                                                format!("Codex requested approval via `{method}`")
                                            });
                                        let action = if lower_method.contains("filechange")
                                            || lower_method.contains("patch")
                                        {
                                            ActionType::PushCode
                                        } else {
                                            ActionType::RunTests
                                        };
                                        let _ = event_tx
                                            .send(ChatTurnEvent::ApprovalRequested {
                                                action,
                                                summary,
                                                repository: req.repository.clone(),
                                                decision_card_id: None,
                                            })
                                            .await;
                                        let decline = json!({
                                            "jsonrpc": "2.0",
                                            "id": rpc_req_id,
                                            "result": { "decision": "decline" }
                                        });
                                        let _ = send_codex_json(
                                            &mut ws,
                                            &decline,
                                            cfg.request_timeout,
                                            &secret_refs,
                                        )
                                        .await;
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

    /// Honest capabilities reflecting the current outbound `/v0/agents` HTTPS dispatch path.
    pub const CAPABILITIES: HarnessCapabilities = HarnessCapabilities {
        supports_streaming: false,
        supports_session_resume: false,
        supports_mcp: false,
        supports_steer: false,
        supports_interrupt: true,
        supports_worktree_edits: false,
    };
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

        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: RuntimeKind::CursorCloud,
                model: req.model.clone(),
                resumed_session: false,
            })
            .await;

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
        body.insert(
            "prompt".to_string(),
            json!({ "text": build_harness_prompt(&req) }),
        );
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
            res = send_fut => res.map_err(|err| ChatProviderError::Unavailable {
                reason: redact_secrets(&err.to_string(), &secrets),
                retryable: true,
            })?,
        };

        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let snippet = read_redacted_error_snippet(&mut resp, &secrets).await;
            return Err(ChatProviderError::Unavailable {
                reason: format!("cursor cloud HTTP {status}: {snippet}"),
                retryable: status >= 500 || status == 429,
            });
        }

        let raw_bytes = tokio::select! {
            _ = cancel_rx.changed() => {
                return Err(ChatProviderError::Interrupted {
                    partial_text: None,
                    reason: "interrupted by owner".to_string(),
                });
            }
            res = read_bounded_http_body(
                &mut resp,
                cfg.max_response_bytes,
                RuntimeKind::CursorCloud,
                &secrets,
            ) => res.map_err(|err| ChatProviderError::Unavailable {
                reason: err.to_string(),
                retryable: true,
            })?,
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
            let safe_text = redact_secrets(&raw_text, &secrets);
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

        let deadline = tokio::time::Instant::now() + req.timeout;
        let mut latest_payload = parsed;
        let mut poll_interval = Duration::from_millis(250);

        let final_summary = loop {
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

        let _ = event_tx
            .send(ChatTurnEvent::DeltaText {
                delta: final_summary.clone(),
            })
            .await;

        Ok(ChatProviderTurnOutput {
            new_handle: None,
            final_text: Some(final_summary),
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
        assert!(!cursor.capabilities.supports_session_resume);
        assert!(!cursor.capabilities.supports_mcp);
        assert!(!cursor.capabilities.supports_steer);
        assert!(cursor.capabilities.supports_interrupt);
        assert!(!cursor.capabilities.supports_worktree_edits);

        let agy = reg.get(RuntimeKind::Antigravity).unwrap().descriptor();
        assert!(!agy.configured);
        assert!(!agy.capabilities.supports_streaming);
        assert!(!agy.capabilities.supports_session_resume);
        assert!(!agy.capabilities.supports_mcp);
        assert!(!agy.capabilities.supports_steer);
        assert!(agy.capabilities.supports_interrupt);
        assert!(!agy.capabilities.supports_worktree_edits);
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
        };

        let (tx1, mut rx1) = mpsc::channel(16);
        let out1 = provider
            .run_turn(base_req.clone(), tx1)
            .await
            .expect("turn 1 should complete");
        assert_eq!(out1.final_text.as_deref(), Some("Done safely"));
        let mut saw_approval_ev = false;
        while let Ok(ev) = rx1.try_recv() {
            if matches!(ev, ChatTurnEvent::ApprovalRequested { .. }) {
                saw_approval_ev = true;
            }
        }
        assert!(
            saw_approval_ev,
            "ApprovalRequested event must be emitted on RPC"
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
}
