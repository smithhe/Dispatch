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
use tokio::sync::{mpsc, watch};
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
        decision_card_id: DecisionCardId,
        approved: bool,
        resolution: String,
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
            if let Ok(provider) = CodexChatProvider::new(cfg) {
                reg.register(Arc::new(provider));
            }
        }

        if let Some(api_key) = non_empty_env(env, "DISPATCH_CURSOR_CLOUD_API_KEY") {
            let base = non_empty_env(env, "DISPATCH_CURSOR_CLOUD_API_URL")
                .unwrap_or(super::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL);
            let cfg = CursorCloudAdapterConfig::new(base, RuntimeSecret::new(api_key));
            if let Ok(provider) = CursorCloudChatProvider::new(cfg) {
                reg.register(Arc::new(provider));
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

        let resumed_session = req.existing_handle.is_some();
        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: RuntimeKind::Antigravity,
                model: req.model.clone(),
                resumed_session,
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

        {
            let mut map = self
                .active_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(&key);
        }

        let was_cancelled = cancel_flag.load(Ordering::SeqCst);
        let acp_result = result.map_err(|_| ChatProviderError::Unavailable {
            reason: "antigravity chat worker panicked".to_string(),
            retryable: true,
        })?;

        match acp_result {
            Ok(resp) => {
                if was_cancelled {
                    return Err(ChatProviderError::Interrupted {
                        partial_text: (!resp.refined_text.trim().is_empty())
                            .then_some(resp.refined_text),
                        reason: "interrupted by owner".to_string(),
                    });
                }
                let _ = event_tx
                    .send(ChatTurnEvent::DeltaText {
                        delta: resp.refined_text.clone(),
                    })
                    .await;
                let handle = json!({
                    "provider": "antigravity",
                    "session_id": req.session_id.as_str(),
                    "last_turn_seq": req.turn_seq,
                });
                Ok(ChatProviderTurnOutput {
                    new_handle: Some(handle),
                    final_text: Some(resp.refined_text),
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
    Steer(String),
    Interrupt(String),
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

        let mut secrets = Vec::new();
        if let Some(ref tok) = cfg.auth_token {
            secrets.push(tok.expose().to_string());
        }
        if let Some(ref bridge) = req.mcp_bridge {
            secrets.push(bridge.worker_token.expose().to_string());
        }
        let secret_refs: Vec<&str> = secrets.iter().map(String::as_str).collect();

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
        ws.send(Message::Text(init_msg.to_string().into()))
            .await
            .map_err(|err| ChatProviderError::Unavailable {
                reason: redact_secrets(&err.to_string(), &secret_refs),
                retryable: true,
            })?;
        let _ = read_codex_rpc_response(&mut ws, 1, cfg.request_timeout, &secret_refs).await?;
        let initialized_note = json!({ "jsonrpc": "2.0", "method": "initialized", "params": {} });
        ws.send(Message::Text(initialized_note.to_string().into()))
            .await
            .map_err(|err| ChatProviderError::Unavailable {
                reason: redact_secrets(&err.to_string(), &secret_refs),
                retryable: true,
            })?;

        // 2. Resume existing thread or start a new thread.
        let existing_thread_id = req
            .existing_handle
            .as_ref()
            .and_then(|v| v.get("thread_id"))
            .and_then(Value::as_str)
            .map(str::to_string);

        let (thread_id, resumed_session) = if let Some(tid) = existing_thread_id {
            let resume_req = json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "thread/resume",
                "params": { "threadId": tid }
            });
            ws.send(Message::Text(resume_req.to_string().into()))
                .await
                .map_err(|err| ChatProviderError::Unavailable {
                    reason: redact_secrets(&err.to_string(), &secret_refs),
                    retryable: true,
                })?;
            match read_codex_rpc_response(&mut ws, 2, cfg.request_timeout, &secret_refs).await {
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
            if let Some(ref cwd) = req.working_directory {
                start_params.insert("cwd".to_string(), json!(cwd));
            }
            if let Some(ref model) = req.model {
                start_params.insert("model".to_string(), json!(model));
            }
            if let Some(ref bridge) = req.mcp_bridge {
                let mut env_obj = serde_json::Map::new();
                for (k, v) in bridge.to_env_pairs() {
                    env_obj.insert(k, Value::String(v.to_string()));
                }
                start_params.insert(
                    "config".to_string(),
                    json!({
                        "mcp_servers": {
                            "dispatch": {
                                "command": cfg.mcp_bin,
                                "env": env_obj,
                            }
                        }
                    }),
                );
            }
            let start_req = json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "thread/start",
                "params": Value::Object(start_params),
            });
            ws.send(Message::Text(start_req.to_string().into()))
                .await
                .map_err(|err| ChatProviderError::Unavailable {
                    reason: redact_secrets(&err.to_string(), &secret_refs),
                    retryable: true,
                })?;
            let result =
                read_codex_rpc_response(&mut ws, 2, cfg.request_timeout, &secret_refs).await?;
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

        // 3. Start turn and register live steer/interrupt control channel.
        let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel::<CodexControlCmd>();
        let key = (req.session_id.clone(), req.turn_id.clone());
        {
            let mut map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.insert(key.clone(), ctrl_tx);
        }

        let turn_start = json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "turn/start",
            "params": {
                "threadId": thread_id,
                "input": [{ "type": "text", "text": build_harness_prompt(&req) }],
            }
        });
        let send_res = ws.send(Message::Text(turn_start.to_string().into())).await;
        if let Err(err) = send_res {
            let mut map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.remove(&key);
            return Err(ChatProviderError::Unavailable {
                reason: redact_secrets(&err.to_string(), &secret_refs),
                retryable: true,
            });
        }

        let mut next_rpc_id: u64 = 10;
        let mut remote_turn_id: Option<String> = None;
        let mut accumulated = String::new();
        let mut final_model = req.model.clone();
        let mut interrupted_reason: Option<String> = None;
        let deadline = tokio::time::Instant::now() + req.timeout;

        let outcome: Result<ChatProviderTurnOutput, ChatProviderError> = loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break Err(ChatProviderError::Unavailable {
                    reason: "codex chat turn timed out".to_string(),
                    retryable: true,
                });
            }

            tokio::select! {
                Some(cmd) = ctrl_rx.recv() => {
                    next_rpc_id += 1;
                    match cmd {
                        CodexControlCmd::Steer(guidance) => {
                            let steer_req = json!({
                                "jsonrpc": "2.0",
                                "id": next_rpc_id,
                                "method": "turn/steer",
                                "params": {
                                    "threadId": thread_id,
                                    "turnId": remote_turn_id,
                                    "input": [{ "type": "text", "text": guidance }],
                                }
                            });
                            let _ = ws.send(Message::Text(steer_req.to_string().into())).await;
                        }
                        CodexControlCmd::Interrupt(reason) => {
                            interrupted_reason = Some(reason.clone());
                            let int_req = json!({
                                "jsonrpc": "2.0",
                                "id": next_rpc_id,
                                "method": "turn/interrupt",
                                "params": {
                                    "threadId": thread_id,
                                    "turnId": remote_turn_id,
                                    "reason": reason,
                                }
                            });
                            let _ = ws.send(Message::Text(int_req.to_string().into())).await;
                        }
                    }
                }
                frame = timeout(remaining, ws.next()) => {
                    match frame {
                        Err(_) => {
                            break Err(ChatProviderError::Unavailable {
                                reason: "codex chat turn timed out".to_string(),
                                retryable: true,
                            });
                        }
                        Ok(None) | Ok(Some(Ok(Message::Close(_)))) => {
                            if let Some(reason) = interrupted_reason {
                                break Err(ChatProviderError::Interrupted {
                                    partial_text: (!accumulated.trim().is_empty()).then_some(accumulated),
                                    reason,
                                });
                            }
                            break Ok(ChatProviderTurnOutput {
                                new_handle: Some(json!({ "provider": "codex", "thread_id": thread_id })),
                                final_text: (!accumulated.trim().is_empty()).then_some(accumulated),
                                model: final_model,
                                interrupted: false,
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
                            if val.get("id").and_then(Value::as_u64) == Some(3) {
                                if let Some(tid) = val
                                    .get("result")
                                    .and_then(|r| r.get("turn"))
                                    .and_then(|t| t.get("id"))
                                    .and_then(Value::as_str)
                                {
                                    remote_turn_id = Some(tid.to_string());
                                }
                                if let Some(err) = val.get("error") {
                                    let msg = err.get("message").and_then(Value::as_str).unwrap_or("codex turn/start failed");
                                    break Err(ChatProviderError::Unavailable {
                                        reason: redact_secrets(msg, &secret_refs),
                                        retryable: true,
                                    });
                                }
                                continue;
                            }
                            if let Some(method) = val.get("method").and_then(Value::as_str) {
                                let params = val.get("params").cloned().unwrap_or_else(|| json!({}));
                                match normalize_codex_notification(method, &params) {
                                    Some(ChatTurnEvent::DeltaText { delta }) => {
                                        accumulated.push_str(&delta);
                                        let _ = event_tx.send(ChatTurnEvent::DeltaText { delta }).await;
                                    }
                                    Some(ChatTurnEvent::TurnCompleted { final_text, model }) => {
                                        if final_model.is_none() {
                                            final_model = model;
                                        }
                                        let resolved_text = if final_text.trim().is_empty() {
                                            accumulated.clone()
                                        } else {
                                            final_text
                                        };
                                        break Ok(ChatProviderTurnOutput {
                                            new_handle: Some(json!({ "provider": "codex", "thread_id": thread_id })),
                                            final_text: (!resolved_text.trim().is_empty()).then_some(resolved_text),
                                            model: final_model,
                                            interrupted: false,
                                        });
                                    }
                                    Some(ChatTurnEvent::TurnInterrupted { partial_text, reason }) => {
                                        let resolved = partial_text.or_else(|| {
                                            (!accumulated.trim().is_empty()).then_some(accumulated.clone())
                                        });
                                        break Err(ChatProviderError::Interrupted {
                                            partial_text: resolved,
                                            reason,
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

        {
            let mut map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.remove(&key);
        }
        outcome
    }

    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
        let Some(tx) = map.get(&(session_id.clone(), turn_id.clone())) else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        tx.send(CodexControlCmd::Steer(guidance.to_string()))
            .map_err(|_| ChatProviderError::TurnNotRunning)
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
        let Some(tx) = map.get(&(session_id.clone(), turn_id.clone())) else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        tx.send(CodexControlCmd::Interrupt(reason.to_string()))
            .map_err(|_| ChatProviderError::TurnNotRunning)
    }
}

async fn read_codex_rpc_response<S>(
    ws: &mut S,
    expected_id: u64,
    wait: Duration,
    secrets: &[&str],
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
                if val.get("id").and_then(Value::as_u64) != Some(expected_id) {
                    continue;
                }
                if let Some(err) = val.get("error") {
                    let msg = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("codex RPC error");
                    let lower = msg.to_ascii_lowercase();
                    if lower.contains("not found") || lower.contains("expired") {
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

    pub const CAPABILITIES: HarnessCapabilities = HarnessCapabilities {
        supports_streaming: false,
        supports_session_resume: true,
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

        let resumed_session = req.existing_handle.is_some();
        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: RuntimeKind::CursorCloud,
                model: req.model.clone(),
                resumed_session,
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

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let key = (req.session_id.clone(), req.turn_id.clone());
        {
            let mut map = self
                .active_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.insert(key.clone(), cancel_tx);
        }

        let mut resp = client
            .post(launch_url)
            .header(AUTHORIZATION, auth_val.clone())
            .json(&Value::Object(body))
            .send()
            .await
            .map_err(|err| {
                let mut map = self
                    .active_cancels
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                map.remove(&key);
                ChatProviderError::Unavailable {
                    reason: redact_secrets(&err.to_string(), &secrets),
                    retryable: true,
                }
            })?;

        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let snippet = read_redacted_error_snippet(&mut resp, &secrets).await;
            let mut map = self
                .active_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(&key);
            return Err(ChatProviderError::Unavailable {
                reason: format!("cursor cloud HTTP {status}: {snippet}"),
                retryable: status >= 500 || status == 429,
            });
        }

        let raw_bytes = read_bounded_http_body(
            &mut resp,
            cfg.max_response_bytes,
            RuntimeKind::CursorCloud,
            &secrets,
        )
        .await
        .map_err(|err| {
            let mut map = self
                .active_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(&key);
            ChatProviderError::Unavailable {
                reason: err.to_string(),
                retryable: true,
            }
        })?;
        let parsed: Value = serde_json::from_slice(&raw_bytes).map_err(|_| {
            let mut map = self
                .active_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(&key);
            ChatProviderError::Unavailable {
                reason: "cursor cloud returned invalid JSON".to_string(),
                retryable: true,
            }
        })?;

        let remote_id = parsed
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("cursor_run")
            .to_string();
        let summary = parsed
            .get("summary")
            .or_else(|| parsed.get("message"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("Cursor Cloud run `{remote_id}` dispatched."));

        if *cancel_rx.borrow() || cancel_rx.has_changed().unwrap_or(false) {
            if let Ok(stop_url) = build_session_url(
                base_url,
                &["v0", "agents"],
                &remote_id,
                &["stop"],
                RuntimeKind::CursorCloud,
            ) {
                let _ = client
                    .post(stop_url)
                    .header(AUTHORIZATION, auth_val)
                    .send()
                    .await;
            }
            let mut map = self
                .active_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(&key);
            return Err(ChatProviderError::Interrupted {
                partial_text: Some(summary),
                reason: "interrupted by owner".to_string(),
            });
        }

        let _ = event_tx
            .send(ChatTurnEvent::DeltaText {
                delta: summary.clone(),
            })
            .await;

        {
            let mut map = self
                .active_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(&key);
        }

        Ok(ChatProviderTurnOutput {
            new_handle: Some(json!({
                "provider": "cursor_cloud",
                "agent_run_id": remote_id,
            })),
            final_text: Some(summary),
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

        let res = match behavior {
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
                                    let mut map = self.active_controls.lock().unwrap_or_else(|e| e.into_inner());
                                    map.remove(&key);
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
        };

        {
            let mut map = self
                .active_controls
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(&key);
        }
        res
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
}
