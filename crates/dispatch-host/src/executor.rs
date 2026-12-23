//! Local harness & per-agent authentication executor running inside `dispatch-host`.
//!
//! Strictly reuses `dispatch-server`'s `ProviderAuthManager`, `ManagedCodexChatProvider`,
//! `CodexChatProvider`, `AntigravityChatProvider`, `AcpChatProvider`, `CursorCloudChatProvider`,
//! and skill discovery with zero duplicated harness code.
//!
//! Security:
//! - Every agent gets its own isolated `0700` home directory under `<data_dir>/agents/<agent_id>/home`.
//! - ZERO CLI OAuth tokens ever leave this machine.

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{AgentId, ChatSessionId, ChatTurnId, DecisionCardId, OrgId, RuntimeKind};
use tokio::sync::{mpsc, oneshot};

use dispatch_server::auth::SecretToken;
use dispatch_server::auth::crypto::generate_public_id;
use dispatch_server::hosts::{
    HostRpcErrorCode, HostRpcRequest, HostRpcResponse, HostRpcResult, InstalledRuntimesSummary,
    RemoteTurnOutput, RemoteTurnStartPayload, TunnelFrame, agent_auth_scope_key,
    agent_isolated_home_dir, run_isolated_cli_logout,
};
use dispatch_server::owner::providers::{
    MODE_CLOUD_API, MODE_EXTERNAL_WS, MODE_LOCAL_ACP, MODE_MANAGED_LOCAL, default_binary_for,
};
use dispatch_server::owner::skills::discover_chat_skills_catalog_for_workspace;
use dispatch_server::runtime::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL;
use dispatch_server::runtime::{
    AcpChatProvider, AntigravityChatProvider, CancelApprovalOutcome, ChatApprovalBridge,
    ChatApprovalDecision, ChatApprovalRequest, ChatProviderError, ChatProviderTurnRequest,
    ChatTurnEvent, CodexAdapterConfig, CodexChatProvider, CursorCloudAdapterConfig,
    CursorCloudChatProvider, DEFAULT_CURSOR_ACP_ARGS, HarnessProvider, ManagedCodexChatProvider,
    ManagedCodexConfig, ManagedCodexSupervisor, ManagedCodexTransport, McpBridgeConfig,
    PendingChatApproval, ProviderAuthError, ProviderAuthManager, ProviderCliTransport,
    RuntimeSecret, StdManagedCodexTransport, build_official_login_spec, build_official_status_spec,
    ensure_persistent_restricted_dir_under, extract_account_hint, is_cli_authenticated,
};
use dispatch_server::writing::config::{AcpHarnessConfig, DEFAULT_ACP_ARGS};

/// Optional factory allowing deterministic test harnesses to inject mock [`HarnessProvider`]
/// instances into `dispatch-host` while exercising the real WebSocket tunnel & RPC protocol.
pub type CustomHarnessFactory =
    Arc<dyn Fn(&RemoteTurnStartPayload) -> Option<Arc<dyn HarnessProvider>> + Send + Sync>;

type PendingApprovalMap = Arc<StdMutex<HashMap<String, oneshot::Sender<ChatApprovalDecision>>>>;
type CachedProviderMap =
    Arc<StdMutex<HashMap<(AgentId, RuntimeKind, String), Arc<dyn HarnessProvider>>>>;

struct ActiveRemoteTurn {
    session_id: ChatSessionId,
    provider: Arc<dyn HarnessProvider>,
}

struct ResolveProviderError {
    code: HostRpcErrorCode,
    message: String,
}

impl ResolveProviderError {
    fn new(code: HostRpcErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    fn into_rpc_result(self) -> HostRpcResult {
        HostRpcResult::Err {
            code: self.code,
            message: self.message,
            partial_text: None,
            retryable: false,
        }
    }
}

/// Executes inbound `dispatch-server` RPC requests on the remote host machine.
#[derive(Clone)]
pub struct HostRuntimeExecutor {
    data_dir: PathBuf,
    mcp_bin: String,
    auth_manager: Arc<ProviderAuthManager>,
    codex_transport: Arc<dyn ManagedCodexTransport>,
    managed_codex_agents: Arc<StdMutex<HashMap<AgentId, Arc<ManagedCodexSupervisor>>>>,
    active_managed_ports: Arc<StdMutex<HashMap<u16, usize>>>,
    cached_providers: CachedProviderMap,
    active_turns: Arc<StdMutex<HashMap<ChatTurnId, ActiveRemoteTurn>>>,
    pending_approvals: PendingApprovalMap,
    custom_harness_factory: Option<CustomHarnessFactory>,
}

impl fmt::Debug for HostRuntimeExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostRuntimeExecutor")
            .field("data_dir", &self.data_dir)
            .field("mcp_bin", &self.mcp_bin)
            .finish()
    }
}

impl HostRuntimeExecutor {
    pub fn new(data_dir: PathBuf) -> Self {
        let mcp_bin =
            std::env::var("DISPATCH_MCP_BIN").unwrap_or_else(|_| "dispatch-mcp".to_string());
        Self {
            data_dir,
            mcp_bin,
            auth_manager: Arc::new(ProviderAuthManager::new()),
            codex_transport: Arc::new(StdManagedCodexTransport),
            managed_codex_agents: Arc::new(StdMutex::new(HashMap::new())),
            active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
            cached_providers: Arc::new(StdMutex::new(HashMap::new())),
            active_turns: Arc::new(StdMutex::new(HashMap::new())),
            pending_approvals: Arc::new(StdMutex::new(HashMap::new())),
            custom_harness_factory: None,
        }
    }

    pub fn with_auth_manager(mut self, auth_manager: Arc<ProviderAuthManager>) -> Self {
        self.auth_manager = auth_manager;
        self
    }

    pub fn with_codex_transport(mut self, transport: Arc<dyn ManagedCodexTransport>) -> Self {
        self.codex_transport = transport;
        self
    }

    pub fn with_custom_harness_factory(mut self, factory: CustomHarnessFactory) -> Self {
        self.custom_harness_factory = Some(factory);
        self
    }

    pub fn cli_transport(&self) -> &Arc<dyn ProviderCliTransport> {
        self.auth_manager.transport()
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// Probes which harness CLIs (`codex`, `agy`, `cursor-agent`) are installed locally.
    pub fn detect_installed_runtimes(&self) -> InstalledRuntimesSummary {
        InstalledRuntimesSummary::detect(self.cli_transport().as_ref())
    }

    /// Delivers a `TurnApprovalResponse` frame received from `dispatch-server` to the waiting turn.
    pub fn deliver_approval_response(
        &self,
        approval_id: &str,
        approved: bool,
        decision_card_id: Option<DecisionCardId>,
        resolution: String,
        reason: Option<String>,
    ) {
        let tx = {
            let mut map = self
                .pending_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(approval_id)
        };
        if let Some(tx) = tx {
            let decision = if approved {
                if let Some(card_id) = decision_card_id {
                    ChatApprovalDecision::Approved {
                        decision_card_id: card_id,
                        resolution,
                    }
                } else {
                    ChatApprovalDecision::Rejected {
                        decision_card_id: None,
                        resolution: "declined".to_string(),
                        reason: Some("missing decision card id on approval response".to_string()),
                    }
                }
            } else {
                ChatApprovalDecision::Rejected {
                    decision_card_id,
                    resolution,
                    reason,
                }
            };
            let _ = tx.send(decision);
        }
    }

    /// Rejects all pending approval waiters when the WebSocket tunnel drops so turns fail fast.
    pub fn fail_pending_approvals_on_disconnect(&self) {
        let waiters: Vec<oneshot::Sender<ChatApprovalDecision>> = {
            let mut map = self
                .pending_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.drain().map(|(_, tx)| tx).collect()
        };
        for tx in waiters {
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: None,
                resolution: "disconnected".to_string(),
                reason: Some("Tunnel connection to dispatch-server was lost".to_string()),
            });
        }
    }

    /// Cleanly cancels active auth sessions, interrupts active turns, and shuts down managed
    /// Codex supervisors during graceful daemon shutdown.
    pub async fn shutdown(&self) {
        self.fail_pending_approvals_on_disconnect();
        let active: Vec<(ChatTurnId, ActiveRemoteTurn)> = {
            let mut map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.drain().collect()
        };
        for (turn_id, entry) in active {
            let _ = entry
                .provider
                .interrupt_turn(&entry.session_id, &turn_id, "dispatch-host shutting down")
                .await;
        }
        let supervisors: Vec<Arc<ManagedCodexSupervisor>> = {
            let mut map = self
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.drain().map(|(_, s)| s).collect()
        };
        for sup in supervisors {
            sup.shutdown().await;
        }
        self.auth_manager.shutdown_all().await;
    }

    /// Dispatches one typed [`HostRpcRequest`] and produces a [`HostRpcResult`].
    pub async fn handle_rpc(
        &self,
        request: HostRpcRequest,
        outbound_tx: mpsc::Sender<TunnelFrame>,
    ) -> HostRpcResult {
        match request {
            HostRpcRequest::AuthProbe {
                agent_id,
                runtime_kind,
                binary_path,
            } => {
                self.handle_auth_probe(&agent_id, runtime_kind, binary_path)
                    .await
            }
            HostRpcRequest::AuthStart {
                agent_id,
                runtime_kind,
                binary_path,
            } => {
                self.handle_auth_start(&agent_id, runtime_kind, binary_path)
                    .await
            }
            HostRpcRequest::AuthStatus {
                agent_id,
                runtime_kind,
                binary_path,
            } => {
                self.handle_auth_status(&agent_id, runtime_kind, binary_path)
                    .await
            }
            HostRpcRequest::AuthSubmitCode {
                agent_id,
                runtime_kind,
                code,
            } => self.handle_auth_submit_code(&agent_id, runtime_kind, SecretToken::new(code)),
            HostRpcRequest::AuthCancel {
                agent_id,
                runtime_kind,
                session_id,
            } => {
                self.handle_auth_cancel(&agent_id, runtime_kind, session_id.as_deref())
                    .await
            }
            HostRpcRequest::AuthLogout {
                agent_id,
                runtime_kind,
                binary_path,
            } => {
                self.handle_auth_logout(&agent_id, runtime_kind, binary_path)
                    .await
            }
            HostRpcRequest::TurnStart { req } => self.handle_turn_start(*req, outbound_tx).await,
            HostRpcRequest::TurnInterrupt {
                session_id,
                turn_id,
                reason,
            } => {
                self.handle_turn_interrupt(&session_id, &turn_id, &reason)
                    .await
            }
            HostRpcRequest::TurnSteer {
                session_id,
                turn_id,
                guidance,
            } => {
                self.handle_turn_steer(&session_id, &turn_id, &guidance)
                    .await
            }
            HostRpcRequest::SessionCompact { org_id, session_id } => {
                self.handle_session_compact(&org_id, &session_id).await
            }
            HostRpcRequest::SkillsList { working_directory } => {
                self.handle_skills_list(working_directory).await
            }
        }
    }

    async fn handle_auth_probe(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        binary_path: Option<String>,
    ) -> HostRpcResult {
        let binary = resolve_binary(runtime_kind, binary_path.as_deref());
        if !self.cli_transport().binary_exists(&binary) {
            return HostRpcResult::Ok {
                payload: HostRpcResponse::AuthProbe {
                    binary_found: false,
                    authenticated: false,
                    account_hint: None,
                    error: Some(format!("CLI binary `{binary}` was not found on this host.")),
                },
            };
        }
        let isolated_home = match agent_isolated_home_dir(&self.data_dir, agent_id) {
            Ok(p) => p,
            Err(err) => {
                return HostRpcResult::Err {
                    code: HostRpcErrorCode::BadRequest,
                    message: err.to_string(),
                    partial_text: None,
                    retryable: false,
                };
            }
        };
        if let Err(err) = ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home) {
            return HostRpcResult::Err {
                code: HostRpcErrorCode::Internal,
                message: format!("failed securing isolated agent home: {err}"),
                partial_text: None,
                retryable: false,
            };
        }
        let spec = build_official_status_spec(runtime_kind, binary, Some(isolated_home));
        match self.cli_transport().run_command(spec).await {
            Ok(out) => {
                let authenticated = is_cli_authenticated(runtime_kind, &out);
                let account_hint = if authenticated {
                    extract_account_hint(runtime_kind, &out)
                } else {
                    None
                };
                HostRpcResult::Ok {
                    payload: HostRpcResponse::AuthProbe {
                        binary_found: true,
                        authenticated,
                        account_hint,
                        error: None,
                    },
                }
            }
            Err(ProviderAuthError::BinaryNotFound(bin)) => HostRpcResult::Ok {
                payload: HostRpcResponse::AuthProbe {
                    binary_found: false,
                    authenticated: false,
                    account_hint: None,
                    error: Some(format!("CLI binary `{bin}` was not found.")),
                },
            },
            Err(err) => HostRpcResult::Ok {
                payload: HostRpcResponse::AuthProbe {
                    binary_found: true,
                    authenticated: false,
                    account_hint: None,
                    error: Some(err.to_string()),
                },
            },
        }
    }

    async fn handle_auth_start(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        binary_path: Option<String>,
    ) -> HostRpcResult {
        let binary = resolve_binary(runtime_kind, binary_path.as_deref());
        if !self.cli_transport().binary_exists(&binary) {
            return HostRpcResult::Err {
                code: HostRpcErrorCode::BinaryMissing,
                message: format!("CLI binary `{binary}` is not installed on this host"),
                partial_text: None,
                retryable: false,
            };
        }
        let isolated_home = match agent_isolated_home_dir(&self.data_dir, agent_id) {
            Ok(p) => p,
            Err(err) => {
                return HostRpcResult::Err {
                    code: HostRpcErrorCode::BadRequest,
                    message: err.to_string(),
                    partial_text: None,
                    retryable: false,
                };
            }
        };
        if let Err(err) = ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home) {
            return HostRpcResult::Err {
                code: HostRpcErrorCode::Internal,
                message: format!("failed securing isolated agent home: {err}"),
                partial_text: None,
                retryable: false,
            };
        }
        let spec = build_official_login_spec(runtime_kind, binary, Some(isolated_home));
        match self
            .auth_manager
            .start_login_scoped(agent_auth_scope_key(agent_id), spec, None)
            .await
        {
            Ok(snapshot) => HostRpcResult::Ok {
                payload: HostRpcResponse::AuthStart { snapshot },
            },
            Err(err) => map_auth_err_to_rpc(err),
        }
    }

    async fn handle_auth_status(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        binary_path: Option<String>,
    ) -> HostRpcResult {
        let snapshot = self
            .auth_manager
            .get_status_scoped(&agent_auth_scope_key(agent_id), runtime_kind);
        let probe = self
            .handle_auth_probe(agent_id, runtime_kind, binary_path)
            .await;
        let (binary_found, authenticated, account_hint) = match probe {
            HostRpcResult::Ok {
                payload:
                    HostRpcResponse::AuthProbe {
                        binary_found,
                        authenticated,
                        account_hint,
                        ..
                    },
            } => (binary_found, authenticated, account_hint),
            _ => (false, false, None),
        };
        HostRpcResult::Ok {
            payload: HostRpcResponse::AuthStatus {
                snapshot,
                binary_found,
                authenticated,
                account_hint,
            },
        }
    }

    fn handle_auth_submit_code(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        code: SecretToken,
    ) -> HostRpcResult {
        match self.auth_manager.submit_code_scoped(
            &agent_auth_scope_key(agent_id),
            runtime_kind,
            code,
        ) {
            Ok(snapshot) => HostRpcResult::Ok {
                payload: HostRpcResponse::AuthSubmitCode { snapshot },
            },
            Err(err) => map_auth_err_to_rpc(err),
        }
    }

    async fn handle_auth_cancel(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        session_id: Option<&str>,
    ) -> HostRpcResult {
        match self
            .auth_manager
            .cancel_scoped(&agent_auth_scope_key(agent_id), runtime_kind, session_id)
            .await
        {
            Ok(snapshot) => HostRpcResult::Ok {
                payload: HostRpcResponse::AuthCancel { snapshot },
            },
            Err(err) => map_auth_err_to_rpc(err),
        }
    }

    async fn handle_auth_logout(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        binary_path: Option<String>,
    ) -> HostRpcResult {
        let _ = self
            .auth_manager
            .cancel_scoped(&agent_auth_scope_key(agent_id), runtime_kind, None)
            .await;
        if runtime_kind == RuntimeKind::Codex {
            let sup = {
                let mut map = self
                    .managed_codex_agents
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                map.remove(agent_id)
            };
            if let Some(sup) = sup {
                sup.shutdown().await;
            }
        }
        {
            let mut cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache.retain(|(aid, _, _), _| aid != agent_id);
        }

        let binary = resolve_binary(runtime_kind, binary_path.as_deref());
        let binary_found = self.cli_transport().binary_exists(&binary);
        if !binary_found {
            return HostRpcResult::Ok {
                payload: HostRpcResponse::AuthLogout {
                    signed_out: true,
                    binary_found: false,
                    error: None,
                },
            };
        }
        let isolated_home = match agent_isolated_home_dir(&self.data_dir, agent_id) {
            Ok(p) => p,
            Err(err) => {
                return HostRpcResult::Err {
                    code: HostRpcErrorCode::BadRequest,
                    message: err.to_string(),
                    partial_text: None,
                    retryable: false,
                };
            }
        };
        let (signed_out, error) = run_isolated_cli_logout(
            self.cli_transport().as_ref(),
            &self.data_dir,
            &isolated_home,
            runtime_kind,
            &binary,
        )
        .await;
        HostRpcResult::Ok {
            payload: HostRpcResponse::AuthLogout {
                signed_out,
                binary_found: true,
                error,
            },
        }
    }

    async fn resolve_provider_for_turn(
        &self,
        req: &RemoteTurnStartPayload,
    ) -> Result<Arc<dyn HarnessProvider>, ResolveProviderError> {
        if let Some(ref factory) = self.custom_harness_factory
            && let Some(custom) = factory(req)
        {
            let cache_key = (
                req.agent_id.clone(),
                req.runtime_kind,
                format!("custom:{}", req.mode),
            );
            self.cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(cache_key, Arc::clone(&custom));
            return Ok(custom);
        }

        let isolated_home = agent_isolated_home_dir(&self.data_dir, &req.agent_id)
            .map_err(|e| ResolveProviderError::new(HostRpcErrorCode::BadRequest, e.to_string()))?;
        let binary = resolve_binary(req.runtime_kind, req.binary_path.as_deref());

        let cache_key = (
            req.agent_id.clone(),
            req.runtime_kind,
            format!("{}:{binary}", req.mode),
        );

        match (req.runtime_kind, req.mode.as_str()) {
            (RuntimeKind::Codex, MODE_MANAGED_LOCAL) => {
                ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home).map_err(
                    |err| {
                        ResolveProviderError::new(
                            HostRpcErrorCode::Internal,
                            format!("failed securing isolated agent home: {err}"),
                        )
                    },
                )?;
                let sup_cfg = ManagedCodexConfig {
                    binary,
                    isolated_home_dir: Some(isolated_home),
                    mcp_bin: self.mcp_bin.clone(),
                    ..ManagedCodexConfig::default()
                };
                let (supervisor, prev) = {
                    let mut map = self
                        .managed_codex_agents
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if let Some(existing) = map.get(&req.agent_id)
                        && existing.config() == &sup_cfg
                    {
                        (Arc::clone(existing), None)
                    } else {
                        let fresh = Arc::new(
                            ManagedCodexSupervisor::with_transport(
                                sup_cfg,
                                Arc::clone(&self.codex_transport),
                            )
                            .with_tracked_ports(Arc::clone(&self.active_managed_ports)),
                        );
                        let old = map.insert(req.agent_id.clone(), Arc::clone(&fresh));
                        (fresh, old)
                    }
                };
                if let Some(old) = prev {
                    old.shutdown().await;
                }
                let provider: Arc<dyn HarnessProvider> =
                    Arc::new(ManagedCodexChatProvider::new(supervisor));
                self.cached_providers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(cache_key, Arc::clone(&provider));
                Ok(provider)
            }
            (RuntimeKind::Codex, MODE_EXTERNAL_WS) => {
                let Some(ref ws_url) = req.ws_url else {
                    return Err(ResolveProviderError::new(
                        HostRpcErrorCode::Unconfigured,
                        "Codex external_ws URL is not configured",
                    ));
                };
                let mut cfg = CodexAdapterConfig::new(ws_url.clone())
                    .with_mcp_bin(&self.mcp_bin)
                    .with_forbidden_loopback_ports(Arc::clone(&self.active_managed_ports));
                if let Some(ref secret) = req.api_secret {
                    cfg = cfg.with_auth_token(RuntimeSecret::new(secret.clone()));
                }
                CodexChatProvider::new(cfg)
                    .map(|p| Arc::new(p) as Arc<dyn HarnessProvider>)
                    .map_err(|err| {
                        ResolveProviderError::new(HostRpcErrorCode::Unavailable, err.to_string())
                    })
            }
            (RuntimeKind::Antigravity, MODE_LOCAL_ACP) => {
                if let Some(cached) = self
                    .cached_providers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&cache_key)
                    .cloned()
                {
                    return Ok(cached);
                }
                ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home).map_err(
                    |err| {
                        ResolveProviderError::new(
                            HostRpcErrorCode::Internal,
                            format!("failed securing isolated agent home: {err}"),
                        )
                    },
                )?;
                let acp_cfg = AcpHarnessConfig {
                    binary,
                    args: DEFAULT_ACP_ARGS.iter().map(|s| (*s).to_string()).collect(),
                    inherit_user_home: false,
                    isolated_home_dir: Some(isolated_home),
                    ..AcpHarnessConfig::default()
                };
                let provider: Arc<dyn HarnessProvider> = AntigravityChatProvider::new(acp_cfg)
                    .map(|p| Arc::new(p.with_mcp_bin(&self.mcp_bin)) as Arc<dyn HarnessProvider>)
                    .map_err(|err| {
                        ResolveProviderError::new(HostRpcErrorCode::Unavailable, err.to_string())
                    })?;
                self.cached_providers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(cache_key, Arc::clone(&provider));
                Ok(provider)
            }
            (RuntimeKind::CursorCloud, MODE_LOCAL_ACP) => {
                if let Some(cached) = self
                    .cached_providers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&cache_key)
                    .cloned()
                {
                    return Ok(cached);
                }
                ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home).map_err(
                    |err| {
                        ResolveProviderError::new(
                            HostRpcErrorCode::Internal,
                            format!("failed securing isolated agent home: {err}"),
                        )
                    },
                )?;
                let acp_cfg = AcpHarnessConfig {
                    binary,
                    args: DEFAULT_CURSOR_ACP_ARGS
                        .iter()
                        .map(|s| (*s).to_string())
                        .collect(),
                    inherit_user_home: false,
                    isolated_home_dir: Some(isolated_home),
                    ..AcpHarnessConfig::default()
                };
                let provider: Arc<dyn HarnessProvider> = AcpChatProvider::cursor_local(acp_cfg)
                    .map(|p| Arc::new(p.with_mcp_bin(&self.mcp_bin)) as Arc<dyn HarnessProvider>)
                    .map_err(|err| {
                        ResolveProviderError::new(HostRpcErrorCode::Unavailable, err.to_string())
                    })?;
                self.cached_providers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(cache_key, Arc::clone(&provider));
                Ok(provider)
            }
            (RuntimeKind::CursorCloud, MODE_CLOUD_API) => {
                let Some(ref api_key) = req.api_secret else {
                    return Err(ResolveProviderError::new(
                        HostRpcErrorCode::Unconfigured,
                        "Cursor Cloud API key is not configured",
                    ));
                };
                let base = req
                    .api_base_url
                    .as_deref()
                    .unwrap_or(DEFAULT_CURSOR_CLOUD_API_URL);
                let cfg = CursorCloudAdapterConfig::new(base, RuntimeSecret::new(api_key.clone()));
                CursorCloudChatProvider::new(cfg)
                    .map(|p| Arc::new(p) as Arc<dyn HarnessProvider>)
                    .map_err(|err| {
                        ResolveProviderError::new(HostRpcErrorCode::Unavailable, err.to_string())
                    })
            }
            _ => Err(ResolveProviderError::new(
                HostRpcErrorCode::Unconfigured,
                format!("unsupported runtime mode `{}`", req.mode),
            )),
        }
    }

    async fn handle_turn_start(
        &self,
        req: RemoteTurnStartPayload,
        outbound_tx: mpsc::Sender<TunnelFrame>,
    ) -> HostRpcResult {
        let provider = match self.resolve_provider_for_turn(&req).await {
            Ok(p) => p,
            Err(err) => return err.into_rpc_result(),
        };

        let turn_id = req.turn_id.clone();
        let session_id = req.session_id.clone();
        {
            let mut map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.insert(
                turn_id.clone(),
                ActiveRemoteTurn {
                    session_id: session_id.clone(),
                    provider: Arc::clone(&provider),
                },
            );
        }

        let (event_tx, mut event_rx) = mpsc::channel::<ChatTurnEvent>(64);
        let fwd_tx = outbound_tx.clone();
        let fwd_turn_id = turn_id.clone();
        let fwd_task = tokio::spawn(async move {
            while let Some(event) = event_rx.recv().await {
                if fwd_tx
                    .send(TunnelFrame::TurnEvent {
                        turn_id: fwd_turn_id.clone(),
                        event,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        let approval_bridge: Arc<dyn ChatApprovalBridge> = Arc::new(TunnelChatApprovalBridge {
            turn_id: turn_id.clone(),
            outbound_tx,
            pending_approvals: Arc::clone(&self.pending_approvals),
        });

        let mcp_bridge = req.mcp_bridge.map(|m| {
            let mut cfg = McpBridgeConfig::new(m.server_url, RuntimeSecret::new(m.worker_token));
            cfg.extra_env = m.extra_env;
            cfg
        });

        let provider_req = ChatProviderTurnRequest {
            org_id: req.org_id,
            session_id,
            turn_id: turn_id.clone(),
            turn_seq: req.turn_seq,
            agent_id: req.agent_id,
            agent_name: req.agent_name,
            agent_role: req.agent_role,
            model: req.model,
            profile: req.profile,
            prompt: req.prompt,
            workspace_context: req.workspace_context,
            history: req.history,
            effective_autonomy: req.effective_autonomy,
            working_directory: req.working_directory,
            repository: req.repository,
            base_ref: req.base_ref,
            existing_handle: req.existing_handle,
            mcp_bridge,
            timeout: Duration::from_millis(req.timeout_ms.max(100)),
            approval_bridge: Some(approval_bridge),
            approval_timeout: req
                .approval_timeout_ms
                .map(|ms| Duration::from_millis(ms.max(50))),
        };

        let result = provider.run_turn(provider_req, event_tx).await;
        let _ = fwd_task.await;

        self.active_turns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&turn_id);

        match result {
            Ok(output) => HostRpcResult::Ok {
                payload: HostRpcResponse::TurnCompleted {
                    output: RemoteTurnOutput::from(output),
                },
            },
            Err(err) => map_chat_err_to_rpc(err),
        }
    }

    async fn handle_turn_interrupt(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> HostRpcResult {
        let provider = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.get(turn_id).map(|e| Arc::clone(&e.provider))
        };
        let Some(provider) = provider else {
            return HostRpcResult::Err {
                code: HostRpcErrorCode::TurnNotRunning,
                message: "turn is not running on this host".to_string(),
                partial_text: None,
                retryable: false,
            };
        };
        match provider.interrupt_turn(session_id, turn_id, reason).await {
            Ok(()) => HostRpcResult::Ok {
                payload: HostRpcResponse::Ack,
            },
            Err(err) => map_chat_err_to_rpc(err),
        }
    }

    async fn handle_turn_steer(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> HostRpcResult {
        let provider = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.get(turn_id).map(|e| Arc::clone(&e.provider))
        };
        let Some(provider) = provider else {
            return HostRpcResult::Err {
                code: HostRpcErrorCode::TurnNotRunning,
                message: "turn is not running on this host".to_string(),
                partial_text: None,
                retryable: false,
            };
        };
        match provider.steer_turn(session_id, turn_id, guidance).await {
            Ok(()) => HostRpcResult::Ok {
                payload: HostRpcResponse::Ack,
            },
            Err(err) => map_chat_err_to_rpc(err),
        }
    }

    async fn handle_session_compact(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> HostRpcResult {
        let providers: Vec<Arc<dyn HarnessProvider>> = {
            let cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache.values().cloned().collect()
        };
        for provider in providers {
            provider.evict_session(org_id, session_id).await;
        }
        HostRpcResult::Ok {
            payload: HostRpcResponse::Ack,
        }
    }

    async fn handle_skills_list(&self, working_directory: Option<String>) -> HostRpcResult {
        let path = working_directory.map(PathBuf::from);
        let catalog = tokio::task::spawn_blocking(move || {
            discover_chat_skills_catalog_for_workspace(path.as_deref())
        })
        .await;
        match catalog {
            Ok(catalog) => HostRpcResult::Ok {
                payload: HostRpcResponse::SkillsList { catalog },
            },
            Err(_) => HostRpcResult::Err {
                code: HostRpcErrorCode::Internal,
                message: "skills discovery failed".to_string(),
                partial_text: None,
                retryable: true,
            },
        }
    }
}

struct TunnelChatApprovalBridge {
    turn_id: ChatTurnId,
    outbound_tx: mpsc::Sender<TunnelFrame>,
    pending_approvals: PendingApprovalMap,
}

#[async_trait]
impl ChatApprovalBridge for TunnelChatApprovalBridge {
    async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
        let approval_id = generate_public_id("happr_", 12).ok()?;
        let synthetic_card_id = DecisionCardId::new(approval_id.clone()).ok()?;
        let (tx, rx) = oneshot::channel::<ChatApprovalDecision>();

        {
            let mut map = self
                .pending_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.insert(approval_id.clone(), tx);
        }

        let waiters_for_drop = Arc::clone(&self.pending_approvals);
        let key_for_drop = approval_id.clone();
        let pending = PendingChatApproval::new(synthetic_card_id, rx, move || {
            waiters_for_drop
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&key_for_drop)
                .is_some()
        });

        if self
            .outbound_tx
            .send(TunnelFrame::TurnApprovalRequest {
                approval_id,
                turn_id: self.turn_id.clone(),
                action: req.action,
                summary: req.summary,
                repository: req.repository,
            })
            .await
            .is_err()
        {
            drop(pending);
            return None;
        }

        Some(pending)
    }

    async fn cancel_approval(
        &self,
        decision_card_id: &DecisionCardId,
        resolution: &str,
        reason: &str,
    ) -> CancelApprovalOutcome {
        let approval_id = decision_card_id.as_str().to_string();
        let _ = self
            .outbound_tx
            .send(TunnelFrame::TurnApprovalCancel {
                approval_id,
                decision_card_id: None,
                resolution: resolution.to_string(),
                reason: reason.to_string(),
            })
            .await;
        CancelApprovalOutcome::Cancelled
    }
}

fn resolve_binary(runtime_kind: RuntimeKind, custom: Option<&str>) -> String {
    custom
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| default_binary_for(runtime_kind).to_string())
}

fn map_auth_err_to_rpc(err: ProviderAuthError) -> HostRpcResult {
    let code = match err {
        ProviderAuthError::BinaryNotFound(_) => HostRpcErrorCode::BinaryMissing,
        ProviderAuthError::SessionAlreadyActive => HostRpcErrorCode::SessionAlreadyActive,
        ProviderAuthError::NoActiveSession => HostRpcErrorCode::NoActiveSession,
        ProviderAuthError::CodeInputNotSupported => HostRpcErrorCode::CodeInputNotSupported,
        ProviderAuthError::InvalidCode(_) => HostRpcErrorCode::BadRequest,
        ProviderAuthError::CommandFailed(_) => HostRpcErrorCode::Unavailable,
    };
    HostRpcResult::Err {
        code,
        message: err.to_string(),
        partial_text: None,
        retryable: false,
    }
}

fn map_chat_err_to_rpc(err: ChatProviderError) -> HostRpcResult {
    match err {
        ChatProviderError::Unconfigured => HostRpcResult::Err {
            code: HostRpcErrorCode::Unconfigured,
            message: "chat harness provider is not configured".to_string(),
            partial_text: None,
            retryable: false,
        },
        ChatProviderError::UnsupportedCapability(msg) => HostRpcResult::Err {
            code: HostRpcErrorCode::UnsupportedCapability,
            message: msg.to_string(),
            partial_text: None,
            retryable: false,
        },
        ChatProviderError::HandleExpired { reason } => HostRpcResult::Err {
            code: HostRpcErrorCode::HandleExpired,
            message: reason,
            partial_text: None,
            retryable: true,
        },
        ChatProviderError::TurnNotRunning => HostRpcResult::Err {
            code: HostRpcErrorCode::TurnNotRunning,
            message: "turn is not currently running".to_string(),
            partial_text: None,
            retryable: false,
        },
        ChatProviderError::Interrupted {
            partial_text,
            reason,
        } => HostRpcResult::Err {
            code: HostRpcErrorCode::Interrupted,
            message: reason,
            partial_text,
            retryable: false,
        },
        ChatProviderError::Unavailable { reason, retryable } => HostRpcResult::Err {
            code: HostRpcErrorCode::Unavailable,
            message: reason,
            partial_text: None,
            retryable,
        },
    }
}
