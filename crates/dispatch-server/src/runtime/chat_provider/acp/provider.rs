//! Generic persistent streaming ACP v1 stdio [`HarnessProvider`] implementation and session pool.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dispatch_core::{
    ChatAutonomyMode, ChatSessionId, ChatTurnId, DecisionCardId, OrgId, RuntimeKind,
};
use dispatch_kernels::runtime::acp_policy::{
    self as kernel_acp, AcpAutoAllowReason, AcpDeclineReason, AcpPermissionDecision,
    ApprovalDecision, LeaseActive, OperationFacts, PermissionOptionSelection,
};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::timeout;

use crate::writing::config::AcpHarnessConfig;

use super::super::super::DEFAULT_MAX_RESPONSE_BYTES;
use super::super::contract::{
    ActiveReasonCancels, HarnessProvider, MAX_PAUSED_BUFFERED_BYTES, MAX_PAUSED_BUFFERED_FRAMES,
    MapEntryGuard,
};
use super::super::normalization::{
    build_harness_prompt, extract_acp_prompt_result_used_tokens, normalize_acp_notification,
    normalize_acp_notification_with_state_and_secrets, paragraph_break_separator,
    push_bounded_accumulated, sanitize_provider_event, sanitize_provider_text,
};
use super::super::permissions::{
    CursorPermissionCorrelation, CursorTrackedToolCalls, acp_permission_looks_like_mcp,
    acp_permission_paths_confined, action_type_to_kernel, autonomy_to_kernel,
    build_acp_chat_permission_response, build_acp_chat_permission_response_for_selection,
    classify_acp_permission_request, classify_acp_tool_kind_class,
    comms_room_scoped_bridge_room_id, correlate_cursor_acp_permission_request,
    desired_acp_mode_for_autonomy, extract_acp_permission_options,
    is_safe_read_only_acp_permission_for_correlation,
    is_verified_comms_room_mcp_permission_request_for_runtime,
    is_verified_dispatch_chat_mcp_permission_request_for_runtime,
    is_workspace_confined_acp_command_permission_request, os_sandbox_from_kernel,
    record_cursor_acp_tool_call_update, redacted_acp_permission_log_fields,
    retire_all_cursor_tool_calls, retire_cursor_permission_request_tool_calls,
};
use super::super::types::{
    CancelApprovalOutcome, ChatApprovalDecision, ChatApprovalRequest, ChatProviderError,
    ChatProviderTurnOutput, ChatProviderTurnRequest, ChatTurnEvent, HarnessCapabilities,
    HarnessProviderDescriptor,
};
use super::handshake::{
    AcpHandshakeObservations, acp_init_advertises_auth_method, build_acp_chat_client_capabilities,
    classify_acp_set_model_error, extract_acp_mode_from_config_options,
    extract_acp_model_from_config_options, extract_acp_session_mode_info,
    extract_acp_session_model_info, extract_acp_update_mode, extract_acp_update_model,
    is_acp_model_rejection_error, is_acp_set_model_session_expired_error,
    read_acp_handshake_response, read_acp_handshake_response_raw,
};
use super::mcp::{
    AcpMcpTokenFile, ActiveAcpMcpTokenGuard, build_acp_chat_mcp_servers, fingerprint_mcp_bridge,
    probe_mcp_dynamic_token_file,
};
use super::steer::{AcpSteerCmd, AcpSteerState, ActiveAcpSteers, is_acp_prompt_cancelled_error};
use super::transport::{AcpChatConnection, AcpChatTransport, StdAcpChatTransport};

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

const DEFAULT_MAX_LIVE_ACP_SESSIONS: usize = 16;
const DEFAULT_LIVE_ACP_SESSION_IDLE_TTL: Duration = Duration::from_secs(180);

pub(in crate::runtime::chat_provider) struct LiveAcpSession {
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

pub(in crate::runtime::chat_provider) type LiveAcpSessionPool =
    Arc<StdMutex<HashMap<(OrgId, ChatSessionId), LiveAcpSession>>>;

/// Reusable persistent streaming ACP v1 stdio chat harness provider shared by
/// Antigravity (`agy acp --stdio`) and Local Cursor (`cursor-agent acp`).
pub struct AcpChatProvider {
    runtime_kind: RuntimeKind,
    provider_id: String,
    display_name: String,
    handle_provider_tag: &'static str,
    diagnostic_label: &'static str,
    pub(in crate::runtime::chat_provider) config: Option<AcpHarnessConfig>,
    transport: Option<Arc<dyn AcpChatTransport>>,
    mcp_bin: String,
    probe_mcp_capabilities: bool,
    models: Vec<String>,
    active_cancels: ActiveReasonCancels,
    pub(in crate::runtime::chat_provider) active_steers: ActiveAcpSteers,
    pub(in crate::runtime::chat_provider) live_sessions: LiveAcpSessionPool,
    pool_epoch: Arc<AtomicU64>,
    pool_closed: AtomicBool,
    pub(in crate::runtime::chat_provider) sweep_task_active: Arc<AtomicBool>,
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
    pub(in crate::runtime::chat_provider) fn with_steer_cancel_timeout(
        mut self,
        timeout: Duration,
    ) -> Self {
        self.steer_cancel_timeout = timeout;
        self
    }

    /// Enables or disables live `dispatch-mcp --print-capabilities` probing in tests.
    #[cfg(test)]
    pub(in crate::runtime::chat_provider) fn with_mcp_capability_probing(
        mut self,
        enabled: bool,
    ) -> Self {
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
