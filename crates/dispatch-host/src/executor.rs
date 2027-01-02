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
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{AgentId, ChatSessionId, ChatTurnId, DecisionCardId, OrgId, RuntimeKind};
use dispatch_kernels::runtime::epoch_fence::{
    AgentEpochs, CacheChange, ProviderEpochs, ProviderMode, Registration, TurnLease, advance,
    can_start, current,
};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

use dispatch_server::auth::SecretToken;
use dispatch_server::auth::crypto::generate_public_id;
use dispatch_server::hosts::{
    HostRpcErrorCode, HostRpcRequest, HostRpcResponse, HostRpcResult, InstalledRuntimesSummary,
    ModelDiscoveryContext, RemoteTurnOutput, RemoteTurnStartPayload, TunnelFrame,
    agent_auth_scope_key, agent_isolated_home_dir, clear_isolated_home_contents,
    discover_agent_models, run_isolated_cli_logout,
};
use dispatch_server::owner::providers::{
    MODE_CLOUD_API, MODE_EXTERNAL_WS, MODE_LOCAL_ACP, MODE_MANAGED_LOCAL, default_binary_for,
    validate_official_binary_path,
};
use dispatch_server::owner::skills::discover_chat_skills_catalog_from_scoped;
use dispatch_server::runtime::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL;
use dispatch_server::runtime::{
    AcpChatProvider, AntigravityChatProvider, CancelApprovalOutcome, ChatApprovalBridge,
    ChatApprovalDecision, ChatApprovalRequest, ChatProviderError, ChatProviderTurnRequest,
    ChatSessionCompactRequest, ChatTurnEvent, CodexAdapterConfig, CodexChatProvider,
    CursorCloudAdapterConfig, CursorCloudChatProvider, DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
    DEFAULT_CURSOR_ACP_ARGS, HarnessProvider, ManagedCodexChatProvider, ManagedCodexConfig,
    ManagedCodexSupervisor, ManagedCodexTransport, McpBridgeConfig, PendingChatApproval,
    ProviderAuthError, ProviderAuthManager, ProviderCliTransport, RuntimeSecret,
    StdManagedCodexTransport, build_official_login_spec, build_official_status_spec,
    ensure_persistent_restricted_dir_under, extract_account_hint, is_cli_authenticated,
};
use dispatch_server::writing::config::{AcpHarnessConfig, DEFAULT_ACP_ARGS};

/// Optional factory allowing deterministic test harnesses to inject mock [`HarnessProvider`]
/// instances into `dispatch-host` while exercising the real WebSocket tunnel & RPC protocol.
pub type CustomHarnessFactory =
    Arc<dyn Fn(&RemoteTurnStartPayload) -> Option<Arc<dyn HarnessProvider>> + Send + Sync>;

type PendingApprovalMap = Arc<StdMutex<HashMap<String, oneshot::Sender<ChatApprovalDecision>>>>;
type PendingRegistrationMap =
    Arc<StdMutex<HashMap<String, oneshot::Sender<Option<DecisionCardId>>>>>;
type PendingCancelAckMap = Arc<StdMutex<HashMap<String, oneshot::Sender<CancelApprovalOutcome>>>>;
type CardToApprovalMap = Arc<StdMutex<HashMap<DecisionCardId, String>>>;
type CardServerClaimedMap = Arc<StdMutex<HashMap<DecisionCardId, Arc<AtomicBool>>>>;
#[derive(Debug, Clone, PartialEq, Eq)]
struct AgentAcpProviderFingerprint {
    runtime_kind: RuntimeKind,
    mode: String,
    binary: String,
}

struct CachedAgentAcpProvider {
    fingerprint: AgentAcpProviderFingerprint,
    provider: Arc<dyn HarnessProvider>,
}

#[derive(Default)]
struct CachedProviderState {
    entries: HashMap<AgentId, CachedAgentAcpProvider>,
    teardown_tasks: JoinSet<()>,
    epochs: HashMap<AgentId, AgentEpochs>,
    shutdown_epoch: u64,
    shutting_down: bool,
}

impl CachedProviderState {
    fn turn_rejection(&self) -> ResolveProviderError {
        if self.shutting_down {
            ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                "dispatch-host is shutting down",
            )
        } else {
            ResolveProviderError::stale()
        }
    }

    // Transfer ownership under the cache lock so shutdown cannot miss a removed runtime.
    // A cancelled resolution drops only its waiter. The task still owns both resources.
    fn track_teardown(
        &mut self,
        provider: Option<CachedAgentAcpProvider>,
        supervisor: Option<Arc<ManagedCodexSupervisor>>,
    ) -> Option<impl Future<Output = Result<(), ResolveProviderError>> + use<>> {
        if provider.is_none() && supervisor.is_none() {
            return None;
        }
        while let Some(result) = self.teardown_tasks.try_join_next() {
            if let Err(err) = result {
                tracing::warn!(error = %err, "provider teardown task failed");
            }
        }
        let (finished, done) = oneshot::channel();
        self.teardown_tasks.spawn(async move {
            let acp_teardown = async move {
                if let Some(entry) = provider {
                    entry.provider.evict_all_sessions().await;
                }
            };
            let codex_teardown = async move {
                if let Some(sup) = supervisor {
                    sup.shutdown().await;
                }
            };
            tokio::join!(acp_teardown, codex_teardown);
            let _ = finished.send(());
        });
        Some(async move {
            done.await.map_err(|_| {
                ResolveProviderError::retryable(
                    HostRpcErrorCode::Unavailable,
                    "provider teardown failed",
                )
            })
        })
    }
}

type CachedProviderMap = Arc<StdMutex<CachedProviderState>>;

const APPROVAL_REGISTER_TIMEOUT: Duration = Duration::from_secs(15);
const APPROVAL_CANCEL_ACK_TIMEOUT: Duration = Duration::from_secs(10);
const SHUTDOWN_TURN_GRACE_WINDOW: Duration = Duration::from_secs(5);

const INTERRUPT_RETRY_INTERVAL: Duration = Duration::from_millis(50);
const INTERRUPT_DELIVERY_TIMEOUT: Duration = Duration::from_secs(15);
// Allow one full tunnel of turns per grace window while older deliveries complete.
const MAX_INTERRUPT_TASKS: usize = 4 * crate::MAX_CONCURRENT_HOST_TURNS;
const DISCONNECTED: &str = "Tunnel connection to dispatch-server was lost";

fn disconnected_result() -> HostRpcResult {
    ResolveProviderError::retryable(HostRpcErrorCode::Unavailable, DISCONNECTED).into_rpc_result()
}

struct ActiveRemoteTurn {
    registration: Registration,
    session_id: ChatSessionId,
    interrupt_requested: watch::Sender<Option<String>>,
    state: TurnState,
}

enum TurnState {
    Starting,
    Running {
        provider: Arc<dyn HarnessProvider>,
        provider_finished: Arc<AtomicBool>,
    },
    Draining,
}

#[derive(Debug)]
struct ResolveProviderError {
    code: HostRpcErrorCode,
    message: String,
    retryable: bool,
}

#[derive(Clone, Copy)]
struct Checkout<'a> {
    snapshot: ProviderEpochs,
    tunnel: Option<(&'a watch::Receiver<bool>, &'a mpsc::Sender<TunnelFrame>)>,
}

impl Checkout<'_> {
    fn check_tunnel(self, actual: u64) -> Result<(), ResolveProviderError> {
        let (reader, writer) = self
            .tunnel
            .map_or((false, false), |(rx, tx)| (*rx.borrow(), tx.is_closed()));
        if !can_start(actual, self.snapshot.connection, reader, writer) {
            return Err(ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                DISCONNECTED,
            ));
        }
        Ok(())
    }
}

fn provider_mode(req: &RemoteTurnStartPayload) -> ProviderMode {
    match (req.runtime_kind, req.mode.as_str()) {
        (RuntimeKind::Antigravity | RuntimeKind::CursorCloud, MODE_LOCAL_ACP) => ProviderMode::Acp,
        (RuntimeKind::Codex, MODE_MANAGED_LOCAL) => ProviderMode::ManagedCodex,
        _ => ProviderMode::Uncached,
    }
}

impl ResolveProviderError {
    fn stale() -> Self {
        Self::retryable(
            HostRpcErrorCode::Unavailable,
            "agent runtime configuration or authentication changed; retry turn",
        )
    }

    fn new(code: HostRpcErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: false,
        }
    }

    fn retryable(code: HostRpcErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: true,
        }
    }

    fn into_rpc_result(self) -> HostRpcResult {
        HostRpcResult::Err {
            code: self.code,
            message: self.message,
            partial_text: None,
            retryable: self.retryable,
        }
    }
}

/// Executes inbound `dispatch-server` RPC requests on the remote host machine.
#[derive(Clone)]
pub struct HostRuntimeExecutor {
    data_dir: PathBuf,
    mcp_bin: String,
    allow_custom_binaries: bool,
    allow_insecure_local_urls: bool,
    auth_manager: Arc<ProviderAuthManager>,
    codex_transport: Arc<dyn ManagedCodexTransport>,
    managed_codex_agents: Arc<StdMutex<HashMap<AgentId, Arc<ManagedCodexSupervisor>>>>,
    active_managed_ports: Arc<StdMutex<HashMap<u16, usize>>>,
    cached_providers: CachedProviderMap,
    active_turns: Arc<StdMutex<HashMap<ChatTurnId, ActiveRemoteTurn>>>,
    next_registration_id: Arc<AtomicU64>,
    active_turn_count: Arc<AtomicUsize>,
    turns_drained_notify: Arc<Notify>,
    interrupt_tasks: Arc<StdMutex<Option<JoinSet<()>>>>,
    active_compaction_count: Arc<AtomicUsize>,
    compactions_drained_notify: Arc<Notify>,
    disconnect_epoch: Arc<AtomicU64>,
    disconnect_notify: Arc<Notify>,
    shutdown_notify: Arc<Notify>,
    pending_registrations: PendingRegistrationMap,
    pending_approvals: PendingApprovalMap,
    pending_cancel_acks: PendingCancelAckMap,
    card_to_approval: CardToApprovalMap,
    card_server_claimed: CardServerClaimedMap,
    custom_harness_factory: Option<CustomHarnessFactory>,
}

impl fmt::Debug for HostRuntimeExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostRuntimeExecutor")
            .field("data_dir", &self.data_dir)
            .field("mcp_bin", &self.mcp_bin)
            .field("allow_custom_binaries", &self.allow_custom_binaries)
            .field("allow_insecure_local_urls", &self.allow_insecure_local_urls)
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
            allow_custom_binaries: false,
            allow_insecure_local_urls: false,
            auth_manager: Arc::new(ProviderAuthManager::new()),
            codex_transport: Arc::new(StdManagedCodexTransport),
            managed_codex_agents: Arc::new(StdMutex::new(HashMap::new())),
            active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
            cached_providers: Arc::new(StdMutex::new(CachedProviderState::default())),
            active_turns: Arc::new(StdMutex::new(HashMap::new())),
            next_registration_id: Arc::new(AtomicU64::new(0)),
            active_turn_count: Arc::new(AtomicUsize::new(0)),
            turns_drained_notify: Arc::new(Notify::new()),
            interrupt_tasks: Arc::new(StdMutex::new(Some(JoinSet::new()))),
            active_compaction_count: Arc::new(AtomicUsize::new(0)),
            compactions_drained_notify: Arc::new(Notify::new()),
            disconnect_epoch: Arc::new(AtomicU64::new(0)),
            disconnect_notify: Arc::new(Notify::new()),
            shutdown_notify: Arc::new(Notify::new()),
            pending_registrations: Arc::new(StdMutex::new(HashMap::new())),
            pending_approvals: Arc::new(StdMutex::new(HashMap::new())),
            pending_cancel_acks: Arc::new(StdMutex::new(HashMap::new())),
            card_to_approval: Arc::new(StdMutex::new(HashMap::new())),
            card_server_claimed: Arc::new(StdMutex::new(HashMap::new())),
            custom_harness_factory: None,
        }
    }

    pub fn with_allow_custom_binaries(mut self, allow: bool) -> Self {
        self.allow_custom_binaries = allow;
        self
    }

    pub fn with_allow_insecure_local_urls(mut self, allow: bool) -> Self {
        self.allow_insecure_local_urls = allow;
        self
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

    /// Delivers the real server [`DecisionCardId`] registration acknowledgement to a waiting
    /// [`TunnelChatApprovalBridge::request_approval`] call.
    pub fn deliver_approval_registered(
        &self,
        approval_id: &str,
        decision_card_id: Option<DecisionCardId>,
    ) {
        let tx = {
            let mut map = self
                .pending_registrations
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(approval_id)
        };
        if let Some(tx) = tx {
            let _ = tx.send(decision_card_id);
        }
    }

    /// Delivers the authoritative server [`CancelApprovalOutcome`] acknowledgement to a waiting
    /// [`TunnelChatApprovalBridge::cancel_approval`] call.
    pub fn deliver_approval_cancel_ack(&self, approval_id: &str, outcome: CancelApprovalOutcome) {
        let tx = {
            let mut map = self
                .pending_cancel_acks
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(approval_id)
        };
        if let Some(tx) = tx {
            let _ = tx.send(outcome);
        }
    }

    /// Rejects all pending approval waiters when the WebSocket tunnel drops so turns fail fast.
    pub fn fail_pending_approvals_on_disconnect(&self) {
        let regs: Vec<oneshot::Sender<Option<DecisionCardId>>> = {
            let mut map = self
                .pending_registrations
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.drain().map(|(_, tx)| tx).collect()
        };
        for tx in regs {
            let _ = tx.send(None);
        }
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
        let cancels: Vec<oneshot::Sender<CancelApprovalOutcome>> = {
            let mut map = self
                .pending_cancel_acks
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.drain().map(|(_, tx)| tx).collect()
        };
        for tx in cancels {
            let _ = tx.send(CancelApprovalOutcome::Failed);
        }
        self.card_to_approval
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.card_server_claimed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    /// Fails pending approvals, cancels in-flight compactions, AND interrupts all running turns
    /// when the WebSocket tunnel drops so zombie work never continues unattended on the remote
    /// host.
    pub async fn handle_tunnel_disconnect(&self) {
        self.begin_disconnect();
        let _ = tokio::time::timeout(SHUTDOWN_TURN_GRACE_WINDOW, self.wait_for_turns(false)).await;
    }

    fn begin_disconnect(&self) {
        {
            // Serialize disconnect with cache commits and reservation/promotion.
            let _cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let _turns = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            let generation = self.disconnect_epoch.load(Ordering::SeqCst);
            self.disconnect_epoch
                .store(advance(generation), Ordering::SeqCst);
        }
        self.disconnect_notify.notify_waiters();
        self.fail_pending_approvals_on_disconnect();
    }

    async fn wait_for_turns(&self, foreground_only: bool) {
        loop {
            let notified = self.turns_drained_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.active_turn_count.load(Ordering::SeqCst) == 0
                || (foreground_only
                    && self
                        .active_turns
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .values()
                        .all(|turn| matches!(turn.state, TurnState::Draining)))
            {
                return;
            }
            notified.await;
        }
    }

    /// Cleanly cancels active auth sessions, interrupts active turns (awaiting a bounded grace
    /// window), drains pooled ACP providers, and shuts down managed Codex supervisors during
    /// graceful daemon shutdown.
    pub async fn shutdown(&self) {
        // Latch sticky `shutting_down` and bump `shutdown_epoch` up front so no new `TurnStart`
        // or `SessionNativeCompact` can pass `snapshot_provider_epochs` during draining.
        {
            let mut cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache.shutting_down = true;
            cache.shutdown_epoch = advance(cache.shutdown_epoch);
        }
        self.shutdown_notify.notify_waiters();
        self.begin_disconnect();
        // The tunnel may have spent its entire grace window already. Wait only
        // for foreground work to finish or hand off to the tracked deliveries.
        let now = Instant::now();
        let grace = now + SHUTDOWN_TURN_GRACE_WINDOW;
        let _ = tokio::time::timeout_at(grace, self.wait_for_turns(true)).await;
        if self.active_compaction_count.load(Ordering::SeqCst) > 0 {
            let _ = tokio::time::timeout_at(grace, async {
                loop {
                    let notified = self.compactions_drained_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if self.active_compaction_count.load(Ordering::SeqCst) == 0 {
                        break;
                    }
                    notified.await;
                }
            })
            .await;
        }
        let deadline = now + INTERRUPT_DELIVERY_TIMEOUT;
        let deliveries = self
            .interrupt_tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(mut deliveries) = deliveries {
            let drain = async {
                while let Some(result) = deliveries.join_next().await {
                    if let Err(err) = result {
                        tracing::warn!(error = %err, "provider interrupt task failed");
                    }
                }
            };
            if tokio::time::timeout_at(deadline, drain).await.is_err() {
                tracing::warn!("timed out draining provider interrupts");
                deliveries.shutdown().await;
            }
        }
        // RPCs that could not hand off their delivery still hold an active turn guard.
        if tokio::time::timeout_at(deadline, self.wait_for_turns(false))
            .await
            .is_err()
        {
            tracing::warn!("timed out draining active turns");
        }
        self.active_turns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        // Atomically drain cached ACP providers and managed Codex supervisors under the strict
        // `cached_providers` -> `managed_codex_agents` lock order, then await async teardown
        // outside the locks.
        let (providers, supervisors, mut teardowns) = {
            let mut cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let providers = cache
                .entries
                .drain()
                .map(|(_, entry)| entry.provider)
                .collect::<Vec<_>>();
            let supervisors = self
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .drain()
                .map(|(_, s)| s)
                .collect::<Vec<_>>();
            (
                providers,
                supervisors,
                std::mem::take(&mut cache.teardown_tasks),
            )
        };
        while let Some(result) = teardowns.join_next().await {
            if let Err(err) = result {
                tracing::warn!(error = %err, "provider teardown task failed");
            }
        }
        for provider in providers {
            provider.evict_all_sessions().await;
        }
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
        let (_conn_closed_tx, conn_closed_rx) = watch::channel(false);
        self.clone()
            .prepare_rpc(request, outbound_tx, conn_closed_rx)
            .await
    }

    // Called synchronously by the reader, in wire order. A following interrupt can see
    // the reservation even if its task is scheduled before the TurnStart task.
    pub(super) fn prepare_rpc(
        self,
        request: HostRpcRequest,
        outbound_tx: mpsc::Sender<TunnelFrame>,
        conn_closed_rx: watch::Receiver<bool>,
    ) -> impl Future<Output = HostRpcResult> + Send + 'static {
        // The tunnel loop advances the epoch between connections, before reconnecting.
        let conn_id = self.disconnect_epoch.load(Ordering::SeqCst);
        let reservation = match &request {
            HostRpcRequest::TurnStart { req }
                if can_start(
                    conn_id,
                    conn_id,
                    *conn_closed_rx.borrow(),
                    outbound_tx.is_closed(),
                ) =>
            {
                Some(self.reserve_turn(req, conn_id))
            }
            _ => None,
        };
        async move {
            if !can_start(
                self.disconnect_epoch.load(Ordering::SeqCst),
                conn_id,
                *conn_closed_rx.borrow(),
                outbound_tx.is_closed(),
            ) {
                return disconnected_result();
            }
            self.execute_rpc(request, outbound_tx, conn_closed_rx, conn_id, reservation)
                .await
        }
    }

    async fn execute_rpc(
        &self,
        request: HostRpcRequest,
        outbound_tx: mpsc::Sender<TunnelFrame>,
        conn_closed_rx: watch::Receiver<bool>,
        conn_id: u64,
        reservation: Option<Result<ActiveTurnGuard, ResolveProviderError>>,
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
            HostRpcRequest::TurnStart { req } => {
                let guard = match reservation {
                    Some(Ok(guard)) => guard,
                    Some(Err(err)) => return err.into_rpc_result(),
                    None => return disconnected_result(),
                };
                self.handle_turn_start(*req, outbound_tx, conn_closed_rx, conn_id, guard)
                    .await
            }
            HostRpcRequest::TurnInterrupt {
                session_id,
                turn_id,
                reason,
            } => {
                self.handle_turn_interrupt(conn_id, &session_id, &turn_id, &reason)
                    .await
            }
            HostRpcRequest::TurnSteer {
                session_id,
                turn_id,
                guidance,
            } => {
                self.handle_turn_steer(conn_id, &session_id, &turn_id, &guidance)
                    .await
            }
            HostRpcRequest::SessionCompact { org_id, session_id } => {
                self.handle_session_compact(&org_id, &session_id).await
            }
            HostRpcRequest::SessionNativeCompact {
                org_id,
                session_id,
                agent_id,
                runtime_kind,
                mode,
                binary_path,
                ws_url,
                api_base_url,
                api_secret,
                existing_handle,
                timeout_ms,
            } => {
                self.handle_session_native_compact(
                    org_id,
                    session_id,
                    agent_id,
                    runtime_kind,
                    mode,
                    binary_path,
                    ws_url,
                    api_base_url,
                    api_secret,
                    existing_handle,
                    timeout_ms,
                    &outbound_tx,
                    conn_closed_rx,
                    conn_id,
                )
                .await
            }
            HostRpcRequest::SkillsList { agent_id } => self.handle_skills_list(&agent_id).await,
            HostRpcRequest::ModelsList {
                agent_id,
                runtime_kind,
                mode,
                binary_path,
                ws_url,
                api_base_url,
                api_secret,
            } => {
                self.handle_models_list(
                    &agent_id,
                    runtime_kind,
                    mode,
                    binary_path,
                    ws_url,
                    api_base_url,
                    api_secret,
                )
                .await
            }
        }
    }

    fn resolve_binary(
        &self,
        runtime_kind: RuntimeKind,
        custom: Option<&str>,
    ) -> Result<String, &'static str> {
        let Some(raw) = custom.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(default_binary_for(runtime_kind).to_string());
        };
        validate_official_binary_path(runtime_kind, raw, self.allow_custom_binaries)?;
        Ok(raw.to_string())
    }

    async fn handle_auth_probe(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        binary_path: Option<String>,
    ) -> HostRpcResult {
        let binary = match self.resolve_binary(runtime_kind, binary_path.as_deref()) {
            Ok(b) => b,
            Err(msg) => {
                return HostRpcResult::Err {
                    code: HostRpcErrorCode::BadRequest,
                    message: msg.to_string(),
                    partial_text: None,
                    retryable: false,
                };
            }
        };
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
        let binary = match self.resolve_binary(runtime_kind, binary_path.as_deref()) {
            Ok(b) => b,
            Err(msg) => {
                return HostRpcResult::Err {
                    code: HostRpcErrorCode::BadRequest,
                    message: msg.to_string(),
                    partial_text: None,
                    retryable: false,
                };
            }
        };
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

    fn provider_epochs(&self, cache: &CachedProviderState, agent_id: &AgentId) -> ProviderEpochs {
        ProviderEpochs {
            connection: self.disconnect_epoch.load(Ordering::SeqCst),
            shutdown: cache.shutdown_epoch,
            epochs: cache.epochs.get(agent_id).copied().unwrap_or_default(),
        }
    }

    fn snapshot_provider_epochs(
        &self,
        agent_id: &AgentId,
    ) -> Result<Checkout<'static>, ResolveProviderError> {
        let cache = self
            .cached_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if cache.shutting_down {
            return Err(ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                "dispatch-host is shutting down",
            ));
        }
        Ok(Checkout {
            snapshot: self.provider_epochs(&cache, agent_id),
            tunnel: None,
        })
    }

    fn ensure_provider_epochs_current(
        &self,
        agent_id: &AgentId,
        checkout: Checkout<'_>,
        mode: ProviderMode,
    ) -> Result<(), ResolveProviderError> {
        let cache = self
            .cached_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let actual = self.provider_epochs(&cache, agent_id);
        checkout.check_tunnel(actual.connection)?;
        if !actual.allows(checkout.snapshot, mode, cache.shutting_down) {
            return Err(cache.turn_rejection());
        }
        Ok(())
    }

    // Apply the entire plan under the cache -> supervisor lock order. The JoinSet
    // owns displaced resources even if the caller is cancelled during teardown.
    fn apply_cache_change(
        cache: &mut CachedProviderState,
        supervisors: &mut HashMap<AgentId, Arc<ManagedCodexSupervisor>>,
        agent_id: &AgentId,
        change: CacheChange,
    ) -> Option<impl Future<Output = Result<(), ResolveProviderError>> + use<>> {
        cache.epochs.insert(agent_id.clone(), change.next);
        let acp = if change.remove_acp {
            cache.entries.remove(agent_id)
        } else {
            None
        };
        let codex = if change.remove_codex {
            supervisors.remove(agent_id)
        } else {
            None
        };
        cache.track_teardown(acp, codex)
    }

    async fn evict_agent_runtime_caches(&self, agent_id: &AgentId) {
        let teardown = {
            let mut cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut supervisors = self
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let change = self.provider_epochs(&cache, agent_id).epochs.evict();
            Self::apply_cache_change(&mut cache, &mut supervisors, agent_id, change)
        };
        if let Some(teardown) = teardown {
            let _ = teardown.await;
        }
    }

    fn select_mode(
        &self,
        cache: &CachedProviderState,
        agent_id: &AgentId,
        checkout: &mut Checkout<'_>,
        mode: ProviderMode,
        replacing: bool,
    ) -> Result<CacheChange, ResolveProviderError> {
        let actual = self.provider_epochs(cache, agent_id);
        checkout.check_tunnel(actual.connection)?;
        let change = actual
            .select(checkout.snapshot, mode, cache.shutting_down, replacing)
            .ok_or_else(|| cache.turn_rejection())?;
        checkout.snapshot.epochs = change.next;
        Ok(change)
    }

    async fn remove_cached_provider_for_agent(
        &self,
        agent_id: &AgentId,
        checkout: &mut Checkout<'_>,
        mode: ProviderMode,
    ) -> Result<(), ResolveProviderError> {
        let teardown = {
            let mut cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut supervisors = self
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let change = self.select_mode(&cache, agent_id, checkout, mode, false)?;
            Self::apply_cache_change(&mut cache, &mut supervisors, agent_id, change)
        };
        if let Some(teardown) = teardown {
            teardown.await?;
        }
        self.ensure_provider_epochs_current(agent_id, *checkout, mode)
    }

    async fn lookup_cached_agent_acp_provider(
        &self,
        agent_id: &AgentId,
        checkout: &mut Checkout<'_>,
        fingerprint: &AgentAcpProviderFingerprint,
    ) -> Result<Option<Arc<dyn HarnessProvider>>, ResolveProviderError> {
        self.remove_cached_provider_for_agent(agent_id, checkout, ProviderMode::Acp)
            .await?;
        let cache = self
            .cached_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let actual = self.provider_epochs(&cache, agent_id);
        checkout.check_tunnel(actual.connection)?;
        if !actual.allows(checkout.snapshot, ProviderMode::Acp, cache.shutting_down) {
            return Err(cache.turn_rejection());
        }
        Ok(cache
            .entries
            .get(agent_id)
            .filter(|entry| &entry.fingerprint == fingerprint)
            .map(|entry| Arc::clone(&entry.provider)))
    }

    async fn cache_agent_acp_provider(
        &self,
        agent_id: &AgentId,
        checkout: &mut Checkout<'_>,
        fingerprint: AgentAcpProviderFingerprint,
        candidate: Arc<dyn HarnessProvider>,
    ) -> Result<Arc<dyn HarnessProvider>, ResolveProviderError> {
        let (resolved, teardown) = {
            let mut cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut supervisors = self
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let replacing = cache
                .entries
                .get(agent_id)
                .is_some_and(|e| e.fingerprint != fingerprint);
            let change =
                self.select_mode(&cache, agent_id, checkout, ProviderMode::Acp, replacing)?;
            let teardown = Self::apply_cache_change(&mut cache, &mut supervisors, agent_id, change);
            let entry = cache
                .entries
                .entry(agent_id.clone())
                .or_insert(CachedAgentAcpProvider {
                    fingerprint,
                    provider: candidate,
                });
            (Arc::clone(&entry.provider), teardown)
        };
        if let Some(teardown) = teardown {
            teardown.await?;
            self.ensure_provider_epochs_current(agent_id, *checkout, ProviderMode::Acp)?;
        }
        Ok(resolved)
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
        self.evict_agent_runtime_caches(agent_id).await;

        let binary = match self.resolve_binary(runtime_kind, binary_path.as_deref()) {
            Ok(b) => b,
            Err(msg) => {
                return HostRpcResult::Err {
                    code: HostRpcErrorCode::BadRequest,
                    message: msg.to_string(),
                    partial_text: None,
                    retryable: false,
                };
            }
        };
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
        let binary_found = self.cli_transport().binary_exists(&binary);
        if !binary_found {
            // Still wipe `<data_dir>/agents/<agent_id>/home` strictly under `data_dir` so
            // residual isolated CLI credentials are removed even when the CLI was uninstalled.
            let error = clear_isolated_home_contents(&self.data_dir, &isolated_home)
                .err()
                .map(|e| format!("failed clearing isolated agent home: {e}"));
            // Re-evict and bump generation after clearing credentials to close any concurrent turn
            // window while logout was executing.
            self.evict_agent_runtime_caches(agent_id).await;
            return HostRpcResult::Ok {
                payload: HostRpcResponse::AuthLogout {
                    signed_out: error.is_none(),
                    binary_found: false,
                    error,
                },
            };
        }
        let (signed_out, error) = run_isolated_cli_logout(
            self.cli_transport().as_ref(),
            &self.data_dir,
            &isolated_home,
            runtime_kind,
            &binary,
        )
        .await;
        // Re-evict and bump generation after CLI logout completes to close any concurrent turn
        // window while logout was executing.
        self.evict_agent_runtime_caches(agent_id).await;
        HostRpcResult::Ok {
            payload: HostRpcResponse::AuthLogout {
                signed_out,
                binary_found: true,
                error,
            },
        }
    }

    #[cfg(test)]
    async fn resolve_provider_for_turn(
        &self,
        req: &RemoteTurnStartPayload,
    ) -> Result<Arc<dyn HarnessProvider>, ResolveProviderError> {
        let mut checkout = self.snapshot_provider_epochs(&req.agent_id)?;
        self.resolve_provider(req, &mut checkout).await
    }

    async fn resolve_provider(
        &self,
        req: &RemoteTurnStartPayload,
        checkout: &mut Checkout<'_>,
    ) -> Result<Arc<dyn HarnessProvider>, ResolveProviderError> {
        let mode = provider_mode(req);
        self.ensure_provider_epochs_current(&req.agent_id, *checkout, mode)?;
        if let Some(ref factory) = self.custom_harness_factory
            && let Some(custom) = factory(req)
        {
            if mode == ProviderMode::Acp {
                let fingerprint = AgentAcpProviderFingerprint {
                    runtime_kind: req.runtime_kind,
                    mode: req.mode.clone(),
                    binary: "custom".to_string(),
                };
                return self
                    .cache_agent_acp_provider(&req.agent_id, checkout, fingerprint, custom)
                    .await;
            }
            self.remove_cached_provider_for_agent(&req.agent_id, checkout, mode)
                .await?;
            return Ok(custom);
        }

        let isolated_home = agent_isolated_home_dir(&self.data_dir, &req.agent_id)
            .map_err(|e| ResolveProviderError::new(HostRpcErrorCode::BadRequest, e.to_string()))?;
        let binary = self
            .resolve_binary(req.runtime_kind, req.binary_path.as_deref())
            .map_err(|msg| ResolveProviderError::new(HostRpcErrorCode::BadRequest, msg))?;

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
                let (supervisor, teardown) = {
                    let mut cache = self
                        .cached_providers
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    let mut map = self
                        .managed_codex_agents
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    let replacing = map
                        .get(&req.agent_id)
                        .is_some_and(|sup| sup.config() != &sup_cfg);
                    let change =
                        self.select_mode(&cache, &req.agent_id, checkout, mode, replacing)?;
                    let teardown =
                        Self::apply_cache_change(&mut cache, &mut map, &req.agent_id, change);
                    let supervisor = map.entry(req.agent_id.clone()).or_insert_with(|| {
                        Arc::new(
                            ManagedCodexSupervisor::with_transport(
                                sup_cfg,
                                Arc::clone(&self.codex_transport),
                            )
                            .with_tracked_ports(Arc::clone(&self.active_managed_ports)),
                        )
                    });
                    (Arc::clone(supervisor), teardown)
                };
                if let Some(teardown) = teardown {
                    teardown.await?;
                    self.ensure_provider_epochs_current(&req.agent_id, *checkout, mode)?;
                }
                Ok(Arc::new(ManagedCodexChatProvider::new(supervisor)))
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
                    .with_enforce_public_ws_ip(!self.allow_insecure_local_urls)
                    .with_forbidden_loopback_ports(Arc::clone(&self.active_managed_ports));
                if let Some(ref secret) = req.api_secret {
                    cfg = cfg.with_auth_token(RuntimeSecret::new(secret.clone()));
                }
                let provider: Arc<dyn HarnessProvider> = CodexChatProvider::new(cfg)
                    .map(|p| Arc::new(p) as Arc<dyn HarnessProvider>)
                    .map_err(|err| {
                        ResolveProviderError::new(HostRpcErrorCode::Unavailable, err.to_string())
                    })?;
                self.remove_cached_provider_for_agent(&req.agent_id, checkout, mode)
                    .await?;
                Ok(provider)
            }
            (RuntimeKind::Antigravity, MODE_LOCAL_ACP) => {
                let fingerprint = AgentAcpProviderFingerprint {
                    runtime_kind: req.runtime_kind,
                    mode: req.mode.clone(),
                    binary: binary.clone(),
                };
                if let Some(cached) = self
                    .lookup_cached_agent_acp_provider(&req.agent_id, checkout, &fingerprint)
                    .await?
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
                    handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
                    ..AcpHarnessConfig::default()
                };
                let provider: Arc<dyn HarnessProvider> = AntigravityChatProvider::new(acp_cfg)
                    .map(|p| Arc::new(p.with_mcp_bin(&self.mcp_bin)) as Arc<dyn HarnessProvider>)
                    .map_err(|err| {
                        ResolveProviderError::new(HostRpcErrorCode::Unavailable, err.to_string())
                    })?;
                self.cache_agent_acp_provider(&req.agent_id, checkout, fingerprint, provider)
                    .await
            }
            (RuntimeKind::CursorCloud, MODE_LOCAL_ACP) => {
                let fingerprint = AgentAcpProviderFingerprint {
                    runtime_kind: req.runtime_kind,
                    mode: req.mode.clone(),
                    binary: binary.clone(),
                };
                if let Some(cached) = self
                    .lookup_cached_agent_acp_provider(&req.agent_id, checkout, &fingerprint)
                    .await?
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
                    handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
                    ..AcpHarnessConfig::default()
                };
                let provider: Arc<dyn HarnessProvider> = AcpChatProvider::cursor_local(acp_cfg)
                    .map(|p| Arc::new(p.with_mcp_bin(&self.mcp_bin)) as Arc<dyn HarnessProvider>)
                    .map_err(|err| {
                        ResolveProviderError::new(HostRpcErrorCode::Unavailable, err.to_string())
                    })?;
                self.cache_agent_acp_provider(&req.agent_id, checkout, fingerprint, provider)
                    .await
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
                let cfg = CursorCloudAdapterConfig::new(base, RuntimeSecret::new(api_key.clone()))
                    .with_enforce_public_api_ip(!self.allow_insecure_local_urls);
                let provider: Arc<dyn HarnessProvider> = CursorCloudChatProvider::new(cfg)
                    .map(|p| Arc::new(p) as Arc<dyn HarnessProvider>)
                    .map_err(|err| {
                        ResolveProviderError::new(HostRpcErrorCode::Unavailable, err.to_string())
                    })?;
                self.remove_cached_provider_for_agent(&req.agent_id, checkout, mode)
                    .await?;
                Ok(provider)
            }
            _ => Err(ResolveProviderError::new(
                HostRpcErrorCode::Unconfigured,
                format!("unsupported runtime mode `{}`", req.mode),
            )),
        }
    }

    fn reserve_turn(
        &self,
        req: &RemoteTurnStartPayload,
        conn_id: u64,
    ) -> Result<ActiveTurnGuard, ResolveProviderError> {
        let turn_id = &req.turn_id;
        let cache = self
            .cached_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let snapshot = self.provider_epochs(&cache, &req.agent_id);
        if !current(snapshot.connection, conn_id) {
            return Err(ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                DISCONNECTED,
            ));
        }
        if !snapshot.allows(snapshot, provider_mode(req), cache.shutting_down) {
            return Err(cache.turn_rejection());
        }
        let mut map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
        let occupied = map.contains_key(turn_id);
        let registration = Registration::reserve(
            snapshot.connection,
            conn_id,
            occupied,
            self.next_registration_id.load(Ordering::Relaxed),
        )
        .ok_or_else(|| {
            ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                if occupied {
                    "turn is already registered"
                } else {
                    "turn registration unavailable"
                },
            )
        })?;
        let mut active = self.active_turn_count.load(Ordering::SeqCst);
        let lease = TurnLease::acquire(registration, &mut active).ok_or_else(|| {
            ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                "active turn count exhausted",
            )
        })?;
        self.next_registration_id
            .store(registration.id, Ordering::Relaxed);
        let (interrupt_requested, interrupt_rx) = watch::channel(None);
        map.insert(
            turn_id.clone(),
            ActiveRemoteTurn {
                registration,
                session_id: req.session_id.clone(),
                interrupt_requested,
                state: TurnState::Starting,
            },
        );
        self.active_turn_count.store(active, Ordering::SeqCst);
        Ok(ActiveTurnGuard {
            interrupt_rx,
            active_turns: Arc::clone(&self.active_turns),
            active_turn_count: Arc::clone(&self.active_turn_count),
            turns_drained_notify: Arc::clone(&self.turns_drained_notify),
            card_to_approval: Arc::clone(&self.card_to_approval),
            card_server_claimed: Arc::clone(&self.card_server_claimed),
            turn_cards: Arc::new(StdMutex::new(Vec::new())),
            turn_id: turn_id.clone(),
            lease,
            snapshot,
        })
    }

    async fn wait_for_disconnect(
        &self,
        conn_id: u64,
        outbound_tx: &mpsc::Sender<TunnelFrame>,
        mut closed: watch::Receiver<bool>,
    ) {
        let notified = self.disconnect_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if current(self.disconnect_epoch.load(Ordering::SeqCst), conn_id) {
            tokio::select! {
                () = &mut notified => {}
                () = outbound_tx.closed() => {}
                _ = closed.wait_for(|stop| *stop) => {}
            }
        }
    }

    async fn handle_turn_start(
        &self,
        req: RemoteTurnStartPayload,
        outbound_tx: mpsc::Sender<TunnelFrame>,
        conn_closed_rx: watch::Receiver<bool>,
        conn_id: u64,
        mut guard: ActiveTurnGuard,
    ) -> HostRpcResult {
        let mode = provider_mode(&req);
        let mut checkout = Checkout {
            snapshot: guard.snapshot,
            tunnel: Some((&conn_closed_rx, &outbound_tx)),
        };
        let disconnected = self.wait_for_disconnect(conn_id, &outbound_tx, conn_closed_rx.clone());
        tokio::pin!(disconnected);
        let interrupted = |reason: &str| ChatProviderError::Interrupted {
            partial_text: None,
            reason: if reason.trim().is_empty() {
                "Turn interrupted before starting".into()
            } else {
                reason.to_owned()
            },
        };
        let provider = tokio::select! {
            biased;
            () = &mut disconnected => return disconnected_result(),
            reason = guard.interrupt_rx.wait_for(Option::is_some) => match reason {
                Ok(reason) => {
                    let reason = reason.as_deref().expect("interrupt reason present");
                    return map_chat_err_to_rpc(interrupted(reason));
                }
                Err(_) => return disconnected_result(),
            },
            result = self.resolve_provider(&req, &mut checkout) => match result {
                Ok(provider) => provider,
                Err(err) => return err.into_rpc_result(),
            },
        };
        if let Err(err) = checkout.check_tunnel(self.disconnect_epoch.load(Ordering::SeqCst)) {
            return err.into_rpc_result();
        }

        let turn_id = req.turn_id.clone();
        let session_id = req.session_id.clone();

        // Always provision a host-local isolated workspace directory under `<data_dir>` and
        // ignore any incoming control-plane `working_directory` path.
        let workspace_dir =
            match agent_session_workspace_dir(&self.data_dir, &req.agent_id, &session_id) {
                Ok(dir) => {
                    if let Err(err) = ensure_persistent_restricted_dir_under(&self.data_dir, &dir) {
                        return HostRpcResult::Err {
                            code: HostRpcErrorCode::Internal,
                            message: format!("failed securing isolated session workspace: {err}"),
                            partial_text: None,
                            retryable: false,
                        };
                    }
                    dir.to_string_lossy().to_string()
                }
                Err(msg) => {
                    return HostRpcResult::Err {
                        code: HostRpcErrorCode::BadRequest,
                        message: msg.to_string(),
                        partial_text: None,
                        retryable: false,
                    };
                }
            };

        let (event_tx, mut event_rx) = mpsc::channel::<ChatTurnEvent>(64);
        let fwd_tx = outbound_tx.clone();
        let fwd_turn_id = turn_id.clone();
        let forward_events = async move {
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
        };

        let approval_bridge: Arc<dyn ChatApprovalBridge> = Arc::new(TunnelChatApprovalBridge {
            turn_id: turn_id.clone(),
            outbound_tx: outbound_tx.clone(),
            pending_registrations: Arc::clone(&self.pending_registrations),
            pending_approvals: Arc::clone(&self.pending_approvals),
            pending_cancel_acks: Arc::clone(&self.pending_cancel_acks),
            card_to_approval: Arc::clone(&self.card_to_approval),
            card_server_claimed: Arc::clone(&self.card_server_claimed),
            turn_cards: Arc::clone(&guard.turn_cards),
        });

        let mcp_bridge = req.mcp_bridge.map(|m| {
            let mut cfg = McpBridgeConfig::new(m.server_url, RuntimeSecret::new(m.worker_token));
            cfg.extra_env = m.extra_env;
            cfg.comms_room_scoped = m.comms_room_scoped;
            cfg
        });

        let provider_req = ChatProviderTurnRequest {
            org_id: req.org_id,
            session_id: session_id.clone(),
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
            working_directory: Some(workspace_dir),
            repository: None,
            base_ref: None,
            existing_handle: req.existing_handle,
            mcp_bridge,
            timeout: Duration::from_millis(req.timeout_ms.max(100)),
            approval_bridge: Some(approval_bridge),
            approval_timeout: req
                .approval_timeout_ms
                .map(|ms| Duration::from_millis(ms.max(50))),
        };

        let provider_finished = Arc::new(AtomicBool::new(false));
        // Publish the provider only at the handoff to run_turn. A setup interrupt and
        // promotion share the map lock, so neither can miss the other.
        {
            let cache = self
                .cached_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let actual = self.provider_epochs(&cache, &provider_req.agent_id);
            if let Err(err) = checkout.check_tunnel(actual.connection) {
                return err.into_rpc_result();
            }
            if !actual.allows(checkout.snapshot, mode, cache.shutting_down) {
                return cache.turn_rejection().into_rpc_result();
            }
            let mut map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            let Some(entry) = map
                .get_mut(&turn_id)
                .filter(|t| guard.lease.registration.owns(t.registration))
            else {
                return disconnected_result();
            };
            if let Some(reason) = guard.interrupt_rx.borrow().as_deref() {
                return map_chat_err_to_rpc(interrupted(reason));
            }
            entry.state = TurnState::Running {
                provider: Arc::clone(&provider),
                provider_finished: Arc::clone(&provider_finished),
            };
        }
        let agent_id = provider_req.agent_id.clone();
        let run_provider = Arc::clone(&provider);
        let run_turn = async move {
            let result = run_provider.run_turn(provider_req, event_tx).await;
            // The host can still be forwarding events after the provider exits.
            provider_finished.store(true, Ordering::Release);
            result
        };
        let mut run = Box::pin(async move { tokio::join!(run_turn, forward_events).0 });
        let mut started = false;
        let result = tokio::select! {
            biased;
            () = &mut disconnected => {
                if started {
                    self.interrupt_disconnected_turn(provider, session_id, guard, run).await;
                }
                return disconnected_result();
            }
            result = async {
                self.ensure_provider_epochs_current(&agent_id, checkout, mode)?;
                // An interrupt may have been acknowledged after publishing Running
                // but before the provider registered its controls.
                if let Some(reason) = guard.interrupt_rx.borrow().as_deref() {
                    return Ok(Err(interrupted(reason)));
                }
                started = true;
                // Registration in the provider can lag behind Running. Keep polling
                // run_turn during retries and while it processes the interrupt ack.
                Ok::<_, ResolveProviderError>(tokio::select! {
                    result = &mut run => result,
                    () = retry_startup_interrupt(
                        &mut guard.interrupt_rx, provider.as_ref(), &session_id, &turn_id
                    ) => run.as_mut().await,
                })
            } => match result {
                Ok(result) => result,
                Err(err) => return err.into_rpc_result(),
            },
        };

        match result {
            Ok(output) => HostRpcResult::Ok {
                payload: HostRpcResponse::TurnCompleted {
                    output: RemoteTurnOutput::from(output),
                },
            },
            Err(err) => map_chat_err_to_rpc(err),
        }
    }

    // Codex can only acknowledge an interrupt if run_turn keeps polling the socket.
    // Register delivery before waiting for the reconnect deadline so even a simultaneous
    // shutdown owns the task. The guard keeps the ID reserved until delivery ends.
    async fn interrupt_disconnected_turn(
        &self,
        provider: Arc<dyn HarnessProvider>,
        session_id: ChatSessionId,
        guard: ActiveTurnGuard,
        mut run: impl Future<Output: Send> + Unpin + Send + 'static,
    ) {
        // Both budgets start with the interrupt. Reconnecting or shutting down
        // partway through delivery must not restart either clock.
        let started = Instant::now();
        let grace = started + SHUTDOWN_TURN_GRACE_WINDOW;
        let turn_id = guard.turn_id.clone();
        let registration = guard.lease.registration;
        let delivery = async move {
            tokio::select! {
                biased;
                result = provider.interrupt_turn(&session_id, &guard.turn_id, DISCONNECTED) => {
                    match result {
                        Ok(()) => { let _ = tokio::time::timeout_at(grace, run).await; }
                        Err(ChatProviderError::TurnNotRunning) => {}
                        Err(err) => tracing::warn!(turn_id = %guard.turn_id, error = %err, "provider interrupt failed"),
                    }
                }
                _ = &mut run => {}
                _ = tokio::time::sleep_until(started + INTERRUPT_DELIVERY_TIMEOUT) => {
                    tracing::warn!(turn_id = %guard.turn_id, "provider interrupt delivery timed out");
                }
            }
            drop(guard);
        };
        let (finished, done) = oneshot::channel();
        let overflow = {
            let mut tasks = self
                .interrupt_tasks
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(tasks) = tasks.as_mut() {
                while tasks.try_join_next().is_some() {}
            }
            if let Some(tasks) = tasks.as_mut()
                && tasks.len() < MAX_INTERRUPT_TASKS
            {
                let mut turns = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
                let Some(turn) = turns
                    .get_mut(&turn_id)
                    .filter(|t| registration.owns(t.registration))
                else {
                    return;
                };
                tasks.spawn(async move {
                    delivery.await;
                    let _ = finished.send(());
                });
                turn.state = TurnState::Draining;
                self.turns_drained_notify.notify_waiters();
                None
            } else {
                Some(delivery)
            }
        };
        if let Some(delivery) = overflow {
            // At capacity or after shutdown took the set, the admitted RPC owns delivery.
            delivery.await;
        } else {
            let _ = tokio::time::timeout_at(grace, done).await;
        }
    }

    async fn handle_turn_interrupt(
        &self,
        conn_id: u64,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> HostRpcResult {
        let (provider, provider_finished, interrupt_requested) = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            let Some(turn) = map.get(turn_id).filter(|t| {
                t.registration.can_control(
                    self.disconnect_epoch.load(Ordering::SeqCst),
                    conn_id,
                    &t.session_id == session_id,
                )
            }) else {
                return map_chat_err_to_rpc(ChatProviderError::TurnNotRunning);
            };
            match &turn.state {
                TurnState::Starting => {
                    turn.interrupt_requested
                        .send_replace(Some(reason.to_owned()));
                    return HostRpcResult::Ok {
                        payload: HostRpcResponse::Ack,
                    };
                }
                TurnState::Running {
                    provider,
                    provider_finished,
                } => (
                    Arc::clone(provider),
                    Arc::clone(provider_finished),
                    turn.interrupt_requested.clone(),
                ),
                TurnState::Draining => {
                    return map_chat_err_to_rpc(ChatProviderError::TurnNotRunning);
                }
            }
        };
        match provider.interrupt_turn(session_id, turn_id, reason).await {
            Ok(()) => HostRpcResult::Ok {
                payload: HostRpcResponse::Ack,
            },
            Err(ChatProviderError::TurnNotRunning)
                if !provider_finished.load(Ordering::Acquire) =>
            {
                // Only retry while the provider may still be registering controls.
                interrupt_requested.send_replace(Some(reason.to_owned()));
                HostRpcResult::Ok {
                    payload: HostRpcResponse::Ack,
                }
            }
            Err(err) => map_chat_err_to_rpc(err),
        }
    }

    async fn handle_turn_steer(
        &self,
        conn_id: u64,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> HostRpcResult {
        let provider = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            let Some(TurnState::Running { provider, .. }) = map
                .get(turn_id)
                .filter(|t| {
                    t.registration.can_control(
                        self.disconnect_epoch.load(Ordering::SeqCst),
                        conn_id,
                        &t.session_id == session_id,
                    )
                })
                .map(|t| &t.state)
            else {
                return map_chat_err_to_rpc(ChatProviderError::TurnNotRunning);
            };
            Arc::clone(provider)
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
            cache
                .entries
                .values()
                .map(|entry| Arc::clone(&entry.provider))
                .collect()
        };
        for provider in providers {
            provider.evict_session(org_id, session_id).await;
        }
        HostRpcResult::Ok {
            payload: HostRpcResponse::Ack,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_session_native_compact(
        &self,
        org_id: OrgId,
        session_id: ChatSessionId,
        agent_id: AgentId,
        runtime_kind: RuntimeKind,
        mode: String,
        binary_path: Option<String>,
        ws_url: Option<String>,
        api_base_url: Option<String>,
        api_secret: Option<String>,
        existing_handle: serde_json::Value,
        timeout_ms: u64,
        outbound_tx: &mpsc::Sender<TunnelFrame>,
        conn_closed_rx: watch::Receiver<bool>,
        conn_id: u64,
    ) -> HostRpcResult {
        // Register in-flight compaction BEFORE checking `shutting_down` / epochs so a concurrent
        // `shutdown()` can never miss this compaction while draining supervisors.
        self.active_compaction_count.fetch_add(1, Ordering::SeqCst);
        let _active_compaction_guard = ActiveCompactionGuard {
            active_compaction_count: Arc::clone(&self.active_compaction_count),
            compactions_drained_notify: Arc::clone(&self.compactions_drained_notify),
        };

        // Arm both signals before the epoch checks and retain them through resolution
        // and execution. The reader may exit while the writer is still open.
        let shutdown_notified = self.shutdown_notify.notified();
        tokio::pin!(shutdown_notified);
        shutdown_notified.as_mut().enable();
        let shutting_down = || {
            ResolveProviderError::retryable(
                HostRpcErrorCode::Unavailable,
                "dispatch-host is shutting down",
            )
            .into_rpc_result()
        };
        let disconnected = self.wait_for_disconnect(conn_id, outbound_tx, conn_closed_rx.clone());
        tokio::pin!(disconnected);
        let mut checkout = match self.snapshot_provider_epochs(&agent_id) {
            Ok(ticket) => Checkout {
                snapshot: ProviderEpochs {
                    connection: conn_id,
                    ..ticket.snapshot
                },
                tunnel: Some((&conn_closed_rx, outbound_tx)),
            },
            Err(err) => return err.into_rpc_result(),
        };

        let Ok(synthetic_turn_id) = ChatTurnId::new("cturn_native_compact") else {
            return HostRpcResult::Err {
                code: HostRpcErrorCode::Internal,
                message: "failed constructing internal compaction turn id".to_string(),
                partial_text: None,
                retryable: false,
            };
        };
        let resolve_req = RemoteTurnStartPayload {
            org_id: org_id.clone(),
            session_id: session_id.clone(),
            turn_id: synthetic_turn_id,
            turn_seq: 0,
            agent_id: agent_id.clone(),
            agent_name: String::new(),
            agent_role: String::new(),
            runtime_kind,
            mode,
            binary_path,
            ws_url,
            api_base_url,
            api_secret,
            model: None,
            profile: None,
            prompt: String::new(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: dispatch_core::ChatAutonomyMode::PlanReadOnly,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: Some(existing_handle.clone()),
            mcp_bridge: None,
            timeout_ms,
            approval_timeout_ms: None,
        };
        let provider = tokio::select! {
            biased;
            () = &mut shutdown_notified => return shutting_down(),
            () = &mut disconnected => return disconnected_result(),
            result = self.resolve_provider(&resolve_req, &mut checkout) => match result {
                Ok(provider) => provider,
                Err(err) => return err.into_rpc_result(),
            },
        };
        if let Err(err) = checkout.check_tunnel(self.disconnect_epoch.load(Ordering::SeqCst)) {
            return err.into_rpc_result();
        }
        if !provider.capabilities().supports_native_compact {
            return HostRpcResult::Err {
                code: HostRpcErrorCode::UnsupportedCapability,
                message: "compact_session".to_string(),
                partial_text: None,
                retryable: false,
            };
        }

        // Always provision a host-local isolated workspace directory under `<data_dir>` and never
        // accept a control-plane filesystem path over the tunnel.
        let workspace_dir =
            match agent_session_workspace_dir(&self.data_dir, &agent_id, &session_id) {
                Ok(dir) => {
                    if let Err(err) = ensure_persistent_restricted_dir_under(&self.data_dir, &dir) {
                        return HostRpcResult::Err {
                            code: HostRpcErrorCode::Internal,
                            message: format!("failed securing isolated session workspace: {err}"),
                            partial_text: None,
                            retryable: false,
                        };
                    }
                    dir.to_string_lossy().to_string()
                }
                Err(msg) => {
                    return HostRpcResult::Err {
                        code: HostRpcErrorCode::BadRequest,
                        message: msg.to_string(),
                        partial_text: None,
                        retryable: false,
                    };
                }
            };

        if let Err(err) =
            self.ensure_provider_epochs_current(&agent_id, checkout, provider_mode(&resolve_req))
        {
            return err.into_rpc_result();
        }
        let compact_req = ChatSessionCompactRequest {
            org_id,
            session_id,
            existing_handle,
            working_directory: Some(workspace_dir),
            timeout: Duration::from_millis(timeout_ms.max(100)),
        };
        let compact_res = tokio::select! {
            biased;
            () = &mut shutdown_notified => return shutting_down(),
            () = &mut disconnected => return disconnected_result(),
            res = provider.compact_session(compact_req) => res,
        };
        match compact_res {
            Ok(out) => HostRpcResult::Ok {
                payload: HostRpcResponse::SessionNativeCompacted {
                    updated_handle: out.updated_handle,
                    used_tokens: out.used_tokens,
                    max_tokens: out.max_tokens,
                },
            },
            Err(err) => map_chat_err_to_rpc(err),
        }
    }

    async fn handle_skills_list(&self, agent_id: &AgentId) -> HostRpcResult {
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
        let catalog = tokio::task::spawn_blocking(move || {
            // Strictly confine remote skill discovery to `<data_dir>/agents/<agent_id>/home`
            // (never scanning the daemon OS user's `$HOME` or process working directory).
            discover_chat_skills_catalog_from_scoped(None, None, None, Some(&isolated_home))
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

    #[allow(clippy::too_many_arguments)]
    async fn handle_models_list(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        mode: String,
        binary_path: Option<String>,
        ws_url: Option<String>,
        api_base_url: Option<String>,
        api_secret: Option<String>,
    ) -> HostRpcResult {
        let result = discover_agent_models(ModelDiscoveryContext {
            agent_id: agent_id.clone(),
            runtime_kind,
            mode,
            binary_path,
            ws_url,
            api_base_url,
            api_secret: api_secret.map(SecretToken::new),
            data_dir: self.data_dir.clone(),
            mcp_bin: self.mcp_bin.clone(),
            allow_custom_binaries: self.allow_custom_binaries,
            allow_local_external_ws: self.allow_insecure_local_urls,
            allow_insecure_local_urls: self.allow_insecure_local_urls,
            allowed_codex_ws_hosts: Vec::new(),
            allowed_cursor_api_hosts: Vec::new(),
            cli_transport: Arc::clone(self.cli_transport()),
            codex_transport: Arc::clone(&self.codex_transport),
            managed_codex_agents: Arc::clone(&self.managed_codex_agents),
            active_managed_ports: Arc::clone(&self.active_managed_ports),
        })
        .await;
        HostRpcResult::Ok {
            payload: HostRpcResponse::ModelsList { result },
        }
    }
}

async fn retry_startup_interrupt(
    requested: &mut watch::Receiver<Option<String>>,
    provider: &dyn HarnessProvider,
    session_id: &ChatSessionId,
    turn_id: &ChatTurnId,
) {
    let reason = match requested.wait_for(Option::is_some).await {
        Ok(value) => value.clone().expect("interrupt reason present"),
        Err(_) => return,
    };
    loop {
        tokio::time::sleep(INTERRUPT_RETRY_INTERVAL).await;
        match provider.interrupt_turn(session_id, turn_id, &reason).await {
            Err(ChatProviderError::TurnNotRunning) => continue,
            Err(err) => tracing::warn!(%turn_id, error = %err, "provider interrupt failed"),
            Ok(()) => {}
        }
        return;
    }
}

struct ActiveTurnGuard {
    interrupt_rx: watch::Receiver<Option<String>>,
    active_turns: Arc<StdMutex<HashMap<ChatTurnId, ActiveRemoteTurn>>>,
    active_turn_count: Arc<AtomicUsize>,
    turns_drained_notify: Arc<Notify>,
    card_to_approval: CardToApprovalMap,
    card_server_claimed: CardServerClaimedMap,
    turn_cards: Arc<StdMutex<Vec<DecisionCardId>>>,
    turn_id: ChatTurnId,
    lease: TurnLease,
    snapshot: ProviderEpochs,
}

impl Drop for ActiveTurnGuard {
    fn drop(&mut self) {
        let cards: Vec<DecisionCardId> = self
            .turn_cards
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        if !cards.is_empty() {
            let mut map = self
                .card_to_approval
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut claimed = self
                .card_server_claimed
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for cid in cards {
                map.remove(&cid);
                claimed.remove(&cid);
            }
        }
        {
            let mut map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            let mut active = self.active_turn_count.load(Ordering::SeqCst);
            let live = map.get(&self.turn_id).map(|turn| turn.registration);
            if self.lease.release(&mut active, live) {
                map.remove(&self.turn_id);
            }
            self.active_turn_count.store(active, Ordering::SeqCst);
        }
        self.turns_drained_notify.notify_waiters();
    }
}

struct ActiveCompactionGuard {
    active_compaction_count: Arc<AtomicUsize>,
    compactions_drained_notify: Arc<Notify>,
}

impl Drop for ActiveCompactionGuard {
    fn drop(&mut self) {
        if self.active_compaction_count.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.compactions_drained_notify.notify_waiters();
        }
    }
}

fn agent_session_workspace_dir(
    data_dir: &Path,
    agent_id: &AgentId,
    session_id: &ChatSessionId,
) -> Result<PathBuf, &'static str> {
    let raw_sid = session_id.as_str();
    if raw_sid.is_empty()
        || raw_sid.contains('/')
        || raw_sid.contains('\\')
        || raw_sid.contains("..")
        || raw_sid.starts_with('-')
        || raw_sid.bytes().any(|b| b.is_ascii_control())
    {
        return Err("invalid session_id for isolated workspace");
    }
    let home = agent_isolated_home_dir(data_dir, agent_id)
        .map_err(|_| "invalid agent_id for isolated workspace")?;
    let agent_root = home
        .parent()
        .ok_or("invalid isolated agent directory layout")?;
    Ok(agent_root.join("workspaces").join(raw_sid))
}

struct TunnelChatApprovalBridge {
    turn_id: ChatTurnId,
    outbound_tx: mpsc::Sender<TunnelFrame>,
    pending_registrations: PendingRegistrationMap,
    pending_approvals: PendingApprovalMap,
    pending_cancel_acks: PendingCancelAckMap,
    card_to_approval: CardToApprovalMap,
    card_server_claimed: CardServerClaimedMap,
    turn_cards: Arc<StdMutex<Vec<DecisionCardId>>>,
}

#[async_trait]
impl ChatApprovalBridge for TunnelChatApprovalBridge {
    async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
        let approval_id = generate_public_id("happr_", 12).ok()?;
        let (reg_tx, reg_rx) = oneshot::channel::<Option<DecisionCardId>>();
        let (dec_tx, dec_rx) = oneshot::channel::<ChatApprovalDecision>();

        {
            self.pending_registrations
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(approval_id.clone(), reg_tx);
            self.pending_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(approval_id.clone(), dec_tx);
        }

        if self
            .outbound_tx
            .send(TunnelFrame::TurnApprovalRequest {
                approval_id: approval_id.clone(),
                turn_id: self.turn_id.clone(),
                action: req.action,
                summary: req.summary,
                repository: req.repository,
            })
            .await
            .is_err()
        {
            self.pending_registrations
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&approval_id);
            self.pending_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&approval_id);
            return None;
        }

        // Wait for `dispatch-server` to return the real persisted `DecisionCardId` so synthetic
        // IDs never leak into persisted chat events.
        let real_card_id = match tokio::time::timeout(APPROVAL_REGISTER_TIMEOUT, reg_rx).await {
            Ok(Ok(Some(card_id))) => card_id,
            _ => {
                self.pending_registrations
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&approval_id);
                self.pending_approvals
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&approval_id);
                return None;
            }
        };

        let server_claimed_waiter = Arc::new(AtomicBool::new(false));
        self.card_to_approval
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(real_card_id.clone(), approval_id.clone());
        self.card_server_claimed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(real_card_id.clone(), Arc::clone(&server_claimed_waiter));
        self.turn_cards
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(real_card_id.clone());

        // Do NOT remove `card_to_approval` inside `on_drop`: providers like `AcpChatProvider`
        // and `CodexChatProvider` may drop `PendingChatApproval` around `cancel_approval`.
        // `cancel_approval` removes the entry on cancel, and `ActiveTurnGuard::drop` prunes any
        // remaining per-turn mappings once the turn completes.
        // Return `false` when `dispatch-server` already claimed/resolved the waiter
        // (`AlreadyResolved`), preventing duplicate contradictory `ApprovalResolved(cancelled)`.
        let waiters_for_drop = Arc::clone(&self.pending_approvals);
        let key_for_drop = approval_id;
        let server_claimed_for_drop = server_claimed_waiter;
        let pending = PendingChatApproval::new(real_card_id, dec_rx, move || {
            let removed = waiters_for_drop
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&key_for_drop)
                .is_some();
            removed && !server_claimed_for_drop.load(Ordering::SeqCst)
        });

        Some(pending)
    }

    async fn cancel_approval(
        &self,
        decision_card_id: &DecisionCardId,
        resolution: &str,
        reason: &str,
    ) -> CancelApprovalOutcome {
        let approval_id = self
            .card_to_approval
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(decision_card_id)
            .unwrap_or_else(|| decision_card_id.as_str().to_string());
        let server_claimed_flag = self
            .card_server_claimed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(decision_card_id);

        let (ack_tx, ack_rx) = oneshot::channel::<CancelApprovalOutcome>();
        self.pending_cancel_acks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(approval_id.clone(), ack_tx);

        if self
            .outbound_tx
            .send(TunnelFrame::TurnApprovalCancel {
                approval_id: approval_id.clone(),
                decision_card_id: Some(decision_card_id.clone()),
                resolution: resolution.to_string(),
                reason: reason.to_string(),
            })
            .await
            .is_err()
        {
            self.pending_cancel_acks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&approval_id);
            return CancelApprovalOutcome::Failed;
        }

        match tokio::time::timeout(APPROVAL_CANCEL_ACK_TIMEOUT, ack_rx).await {
            Ok(Ok(outcome)) => {
                if outcome == CancelApprovalOutcome::AlreadyResolved
                    && let Some(flag) = server_claimed_flag
                {
                    flag.store(true, Ordering::SeqCst);
                }
                outcome
            }
            _ => {
                self.pending_cancel_acks
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&approval_id);
                CancelApprovalOutcome::Failed
            }
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use dispatch_core::ActionType;
    use dispatch_server::runtime::{MockHarnessProvider, MockTurnBehavior};

    fn turn_request() -> RemoteTurnStartPayload {
        serde_json::from_value(serde_json::json!({
            "org_id": "org_turn",
            "session_id": "cses_turn",
            "turn_id": "cturn_turn",
            "turn_seq": 1,
            "agent_id": "agent_turn",
            "agent_name": "Test",
            "agent_role": "Engineer",
            "runtime_kind": RuntimeKind::Codex,
            "mode": MODE_MANAGED_LOCAL,
            "prompt": "test",
            "workspace_context": "",
            "history": [],
            "effective_autonomy": dispatch_core::ChatAutonomyMode::PlanReadOnly,
            "timeout_ms": 30_000,
        }))
        .unwrap()
    }

    fn start_rpc() -> HostRpcRequest {
        HostRpcRequest::TurnStart {
            req: Box::new(turn_request()),
        }
    }

    #[tokio::test]
    async fn disconnect_during_resolution_releases_reservation() {
        use futures_util::FutureExt;

        for close_outbound in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let provider = Arc::new(MockHarnessProvider::new(
                RuntimeKind::Codex,
                Default::default(),
            ));
            let executor = HostRuntimeExecutor::new(tmp.path().into());
            let (tx, rx) = mpsc::channel(8);
            let receiver = StdMutex::new(Some(rx));
            let disconnect = executor.clone();
            let mock = provider.clone();
            let executor = executor.with_custom_harness_factory(Arc::new(move |_| {
                // The reservation now participates in the bounded disconnect drain.
                if close_outbound {
                    receiver.lock().unwrap().take();
                } else {
                    assert!(
                        disconnect
                            .handle_tunnel_disconnect()
                            .now_or_never()
                            .is_none()
                    );
                }
                Some(mock.clone())
            }));
            let result = executor.handle_rpc(start_rpc(), tx).await;
            assert!(matches!(
                result,
                HostRpcResult::Err {
                    code: HostRpcErrorCode::Unavailable,
                    retryable: true,
                    ..
                }
            ));
            assert!(provider.calls().is_empty());
            assert!(executor.active_turns.lock().unwrap().is_empty());
            assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn disconnect_inside_acp_factory_fences_cache_commit() {
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let disconnect = executor.clone();
        let executor = executor.with_custom_harness_factory(Arc::new(move |_| {
            disconnect.begin_disconnect();
            Some(Arc::new(MockHarnessProvider::new(
                RuntimeKind::Antigravity,
                Default::default(),
            )))
        }));
        let mut req = turn_request();
        req.runtime_kind = RuntimeKind::Antigravity;
        req.mode = MODE_LOCAL_ACP.into();
        let (tx, _rx) = mpsc::channel(1);
        let result = executor
            .handle_rpc(HostRpcRequest::TurnStart { req: Box::new(req) }, tx)
            .await;
        assert!(matches!(
            result,
            HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                ..
            }
        ));
        let cache = executor.cached_providers.lock().unwrap();
        assert!(cache.entries.is_empty());
        assert!(cache.epochs.is_empty());
        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn logout_after_reservation_fences_the_unpolled_launch() {
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into()).with_custom_harness_factory(
            Arc::new(|_| panic!("stale launch reached provider factory")),
        );
        let (tx, _rx) = mpsc::channel(1);
        let (_closed, closed_rx) = watch::channel(false);
        let rpc = executor.clone().prepare_rpc(start_rpc(), tx, closed_rx);
        executor
            .evict_agent_runtime_caches(&turn_request().agent_id)
            .await;
        assert!(matches!(
            rpc.await,
            HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                ..
            }
        ));
        assert!(executor.active_turns.lock().unwrap().is_empty());
        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn exhausted_disconnect_epoch_cannot_reopen_or_reserve_turns() {
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        executor
            .disconnect_epoch
            .store(u64::MAX - 1, Ordering::SeqCst);
        executor.begin_disconnect();
        executor.begin_disconnect();
        assert_eq!(executor.disconnect_epoch.load(Ordering::SeqCst), u64::MAX);
        for conn_id in [u64::MAX - 1, u64::MAX] {
            assert!(matches!(
                executor.reserve_turn(&turn_request(), conn_id),
                Err(err) if err.message == DISCONNECTED
            ));
        }
        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn buffered_start_then_close_never_reaches_provider() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::{WebSocketStream, tungstenite::protocol::Role};

        let tmp = tempfile::tempdir().unwrap();
        let mock = Arc::new(MockHarnessProvider::new(
            RuntimeKind::Codex,
            Default::default(),
        ));
        let provider = mock.clone();
        let executor = HostRuntimeExecutor::new(tmp.path().into())
            .with_custom_harness_factory(Arc::new(move |_| Some(provider.clone())));
        let (_shutdown, mut shutdown_rx) = watch::channel(false);
        let (client, server) = tokio::io::duplex(4096);
        let client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut peer = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let exec = executor.clone();
        let task = tokio::spawn(async move {
            crate::run_single_connection(
                &crate::tests::tunnel_credentials(),
                &exec,
                client,
                &mut shutdown_rx,
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            let hello = peer.next().await.unwrap().unwrap();
            assert!(matches!(
                crate::decode_tunnel_frame(hello.to_text().unwrap()).unwrap(),
                TunnelFrame::Hello { .. }
            ));
            // Flush both frames in one write on a single-thread runtime. The dispatched
            // task cannot be polled until the reader has processed the Close.
            let request = TunnelFrame::RpcRequest {
                request_id: "late".into(),
                payload: start_rpc(),
            };
            peer.feed(crate::WsMessage::Text(
                crate::encode_tunnel_frame(&request).unwrap().into(),
            ))
            .await
            .unwrap();
            peer.send(crate::WsMessage::Close(None)).await.unwrap();
            assert!(!task.await.unwrap());
            assert_eq!(executor.next_registration_id.load(Ordering::SeqCst), 1);
            while executor.active_turn_count.load(Ordering::SeqCst) != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("reader and dispatched RPC should both exit");
        assert!(mock.calls().is_empty());
    }

    #[tokio::test]
    async fn reader_close_fences_unpolled_and_resolving_starts_with_live_writer() {
        for before_poll in [true, false] {
            let tmp = tempfile::tempdir().unwrap();
            let (tx, _rx) = mpsc::channel(8);
            let (closed, closed_rx) = watch::channel(false);
            let mock = Arc::new(MockHarnessProvider::new(
                RuntimeKind::Codex,
                Default::default(),
            ));
            let provider = mock.clone();
            let close_during_resolution = closed.clone();
            let executor = HostRuntimeExecutor::new(tmp.path().into()).with_custom_harness_factory(
                Arc::new(move |_| {
                    assert!(
                        !before_poll,
                        "closed reader must prevent provider resolution"
                    );
                    close_during_resolution.send_replace(true);
                    Some(provider.clone())
                }),
            );
            let rpc = executor
                .clone()
                .prepare_rpc(start_rpc(), tx.clone(), closed_rx);
            if before_poll {
                closed.send_replace(true);
            }
            assert!(matches!(
                rpc.await,
                HostRpcResult::Err {
                    code: HostRpcErrorCode::Unavailable,
                    ..
                }
            ));
            assert!(!tx.is_closed());
            assert!(mock.calls().is_empty());
            assert!(executor.active_turns.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn duplicate_start_cannot_replace_managed_supervisor() {
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let req = turn_request();
        let _guard = executor.reserve_turn(&req, 0).unwrap();
        let provider = executor.resolve_provider_for_turn(&req).await.unwrap();
        let running = TurnState::Running {
            provider,
            provider_finished: Arc::new(AtomicBool::new(false)),
        };
        executor
            .active_turns
            .lock()
            .unwrap()
            .get_mut(&req.turn_id)
            .unwrap()
            .state = running;
        let supervisor = || executor.managed_codex_agents.lock().unwrap()[&req.agent_id].clone();
        let original = supervisor();

        let mut duplicate = turn_request();
        duplicate.runtime_kind = RuntimeKind::Antigravity;
        duplicate.mode = MODE_LOCAL_ACP.into();
        let (tx, _rx) = mpsc::channel(8);
        let result = executor
            .handle_rpc(
                HostRpcRequest::TurnStart {
                    req: Box::new(duplicate),
                },
                tx,
            )
            .await;
        assert!(
            matches!(result, HostRpcResult::Err { code: HostRpcErrorCode::Unavailable, message, .. } if message == "turn is already registered")
        );
        assert!(Arc::ptr_eq(&original, &supervisor()));

        executor.begin_disconnect();
        assert!(matches!(
            executor.reserve_turn(&req, 0),
            Err(err) if err.message == DISCONNECTED
        ));
    }

    #[tokio::test]
    async fn interrupt_during_provider_resolution_is_acknowledged_and_prevents_start() {
        use futures_util::FutureExt;
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let control = executor.clone();
        let mock = Arc::new(MockHarnessProvider::new(
            RuntimeKind::Codex,
            Default::default(),
        ));
        let provider = mock.clone();
        let (tx, _rx) = mpsc::channel(8);
        let control_tx = tx.clone();
        let executor = executor.with_custom_harness_factory(Arc::new(move |req| {
            let interrupt = HostRpcRequest::TurnInterrupt {
                session_id: req.session_id.clone(),
                turn_id: req.turn_id.clone(),
                reason: "early stop".into(),
            };
            assert!(matches!(
                control
                    .handle_rpc(interrupt, control_tx.clone())
                    .now_or_never(),
                Some(HostRpcResult::Ok {
                    payload: HostRpcResponse::Ack
                })
            ));
            Some(provider.clone())
        }));
        assert!(matches!(
            executor.handle_rpc(start_rpc(), tx).await,
            HostRpcResult::Err {
                code: HostRpcErrorCode::Interrupted,
                message,
                ..
            } if message == "early stop"
        ));
        assert!(mock.calls().is_empty());
        assert!(executor.active_turns.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn reserved_start_distinguishes_interrupt_from_dropped_sender() {
        use HostRpcErrorCode::{Interrupted, Unavailable};

        for (reason, expected_code, expected_message) in [
            (Some("stop"), Interrupted, "stop"),
            (Some(""), Interrupted, "Turn interrupted before starting"),
            (None, Unavailable, DISCONNECTED),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let executor = HostRuntimeExecutor::new(tmp.path().into());
            let req = turn_request();
            let (tx, _rx) = mpsc::channel(1);
            let (_closed, closed_rx) = watch::channel(false);
            let rpc = executor.clone().prepare_rpc(start_rpc(), tx, closed_rx);
            if let Some(reason) = reason {
                executor
                    .handle_turn_interrupt(0, &req.session_id, &req.turn_id, reason)
                    .await;
            } else {
                executor.active_turns.lock().unwrap().remove(&req.turn_id);
            }
            let HostRpcResult::Err { code, message, .. } = rpc.await else {
                panic!("turn should not start");
            };
            assert_eq!(code, expected_code);
            assert_eq!(message, expected_message);
        }
    }

    #[tokio::test]
    async fn interrupt_after_provider_finishes_while_events_drain() {
        use futures_util::FutureExt;

        let tmp = tempfile::tempdir().unwrap();
        let provider = Arc::new(MockHarnessProvider::new(
            RuntimeKind::Codex,
            dispatch_server::runtime::HarnessCapabilities {
                supports_interrupt: true,
                ..Default::default()
            },
        ));
        let executor = HostRuntimeExecutor::new(tmp.path().into())
            .with_custom_harness_factory(Arc::new(move |_| Some(provider.clone())));
        // The mock returns in one poll. TurnStarted fills the tunnel, leaving
        // forward_events blocked on DeltaText until we read the first frame.
        let (tx, mut rx) = mpsc::channel(1);
        let mut start = std::pin::pin!(executor.handle_rpc(start_rpc(), tx.clone()));
        assert!(start.as_mut().now_or_never().is_none());
        assert_eq!(rx.len(), 1);

        let req = turn_request();
        let interrupt = HostRpcRequest::TurnInterrupt {
            session_id: req.session_id,
            turn_id: req.turn_id,
            reason: "too late".into(),
        };
        let result = executor.handle_rpc(interrupt, tx).await;
        assert!(
            matches!(
                result,
                HostRpcResult::Err {
                    code: HostRpcErrorCode::TurnNotRunning,
                    ..
                }
            ),
            "unexpected interrupt result {result:?}"
        );
        rx.try_recv().unwrap();
        assert!(matches!(
            start.await,
            HostRpcResult::Ok {
                payload: HostRpcResponse::TurnCompleted { .. }
            }
        ));
        assert!(matches!(
            rx.try_recv().unwrap(),
            TunnelFrame::TurnEvent {
                event: ChatTurnEvent::DeltaText { .. },
                ..
            }
        ));
    }

    #[tokio::test]
    async fn disconnect_delivers_codex_interrupt_after_late_start_ack() {
        exercise_codex_interrupt(false).await;
    }

    #[tokio::test]
    async fn interrupt_during_codex_handshake_is_retried_after_registration() {
        exercise_codex_interrupt(true).await;
    }

    async fn exercise_codex_interrupt(during_handshake: bool) {
        use futures_util::{FutureExt, SinkExt, StreamExt};
        use serde_json::{Value, json};
        use tokio_tungstenite::tungstenite::Message;

        let tmp = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let executor =
            HostRuntimeExecutor::new(tmp.path().into()).with_allow_insecure_local_urls(true);
        let mut req = turn_request();
        req.mode = MODE_EXTERNAL_WS.into();
        req.ws_url = Some(format!("ws://{}", listener.local_addr().unwrap()));
        let interrupt = HostRpcRequest::TurnInterrupt {
            session_id: req.session_id.clone(),
            turn_id: req.turn_id.clone(),
            reason: "stop during handshake".into(),
        };
        let (tx, _rx) = mpsc::channel(8);
        let (closed, closed_rx) = watch::channel(false);
        let start = HostRpcRequest::TurnStart { req: Box::new(req) };
        let mut rpc = tokio::spawn(executor.clone().prepare_rpc(start, tx.clone(), closed_rx));

        tokio::time::timeout(Duration::from_secs(10), async {
            let mut shutdown = std::pin::pin!(executor.shutdown());
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            loop {
                let frame = ws.next().await.unwrap().unwrap();
                let msg: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
                let result = match msg["method"].as_str().unwrap() {
                    "initialize" => {
                        if during_handshake {
                            // Running is published, but Codex cannot register controls
                            // until we reply to initialize and thread/start.
                            assert!(matches!(
                                executor.handle_rpc(interrupt.clone(), tx.clone()).await,
                                HostRpcResult::Ok {
                                    payload: HostRpcResponse::Ack
                                }
                            ));
                        }
                        json!({"capabilities": {}})
                    }
                    "initialized" => continue,
                    "thread/start" => json!({"thread":{"id":"thread_late"}}),
                    "turn/start" if during_handshake => json!({"turn":{"id":"turn_late"}}),
                    "turn/start" => {
                        closed.send_replace(true);
                        // Withhold the remote turn ID until the entire foreground grace
                        // window expires. Only the retained turn loop can deliver interrupt.
                        let start = tokio::time::Instant::now();
                        assert!(matches!(
                            (&mut rpc).await.unwrap(),
                            HostRpcResult::Err {
                                code: HostRpcErrorCode::Unavailable,
                                ..
                            }
                        ));
                        assert!(start.elapsed() >= SHUTDOWN_TURN_GRACE_WINDOW);
                        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 1);
                        // Shutdown must immediately join the existing delivery, without
                        // starting another foreground wait or dropping the socket.
                        assert!(shutdown.as_mut().now_or_never().is_none());
                        assert!(executor.interrupt_tasks.lock().unwrap().is_none());
                        json!({"turn":{"id":"turn_late"}})
                    }
                    "turn/interrupt" => {
                        assert_eq!(msg["params"]["turnId"], "turn_late");
                        assert_eq!(msg["params"]["threadId"], "thread_late");
                        if during_handshake {
                            assert_eq!(msg["params"]["reason"], "stop during handshake");
                        } else {
                            assert_eq!(msg["params"]["reason"], DISCONNECTED);
                            assert!(shutdown.as_mut().now_or_never().is_none());
                        }
                        let ack = json!({"jsonrpc":"2.0","id":msg["id"],"result":{}});
                        ws.send(Message::Text(ack.to_string().into()))
                            .await
                            .unwrap();
                        if during_handshake {
                            let stopped =
                                json!({"jsonrpc":"2.0","method":"turn/interrupted","params":{}});
                            ws.send(Message::Text(stopped.to_string().into()))
                                .await
                                .unwrap();
                            assert!(matches!(
                                (&mut rpc).await.unwrap(),
                                HostRpcResult::Err {
                                    code: HostRpcErrorCode::Interrupted,
                                    ..
                                }
                            ));
                        } else {
                            shutdown.await;
                        }
                        break;
                    }
                    other => panic!("unexpected Codex method {other}"),
                };
                let reply = json!({"jsonrpc":"2.0","id":msg["id"],"result":result});
                ws.send(Message::Text(reply.to_string().into()))
                    .await
                    .unwrap();
            }
            assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
        })
        .await
        .expect("Codex must receive the requested interrupt");
    }

    #[derive(Default)]
    struct UnresponsiveProvider {
        started: Notify,
        interrupts: AtomicUsize,
        steers: AtomicUsize,
    }

    #[async_trait]
    impl HarnessProvider for UnresponsiveProvider {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> dispatch_server::runtime::HarnessProviderDescriptor {
            unreachable!()
        }

        async fn run_turn(
            &self,
            _: ChatProviderTurnRequest,
            _: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<dispatch_server::runtime::ChatProviderTurnOutput, ChatProviderError> {
            self.started.notify_one();
            std::future::pending().await
        }

        async fn steer_turn(
            &self,
            _: &ChatSessionId,
            _: &ChatTurnId,
            _: &str,
        ) -> Result<(), ChatProviderError> {
            self.steers.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn interrupt_turn(
            &self,
            _: &ChatSessionId,
            _: &ChatTurnId,
            _: &str,
        ) -> Result<(), ChatProviderError> {
            self.interrupts.fetch_add(1, Ordering::SeqCst);
            std::future::pending().await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_waits_for_interrupts_in_admitted_rpcs() {
        use futures_util::FutureExt;

        for full in [true, false] {
            let tmp = tempfile::tempdir().unwrap();
            let executor = HostRuntimeExecutor::new(tmp.path().into());
            let spy = Arc::new(UnresponsiveProvider::default());
            let req = turn_request();
            let guard = executor.reserve_turn(&req, 0).unwrap();
            let (finish, run) = oneshot::channel();
            let mut rpc = std::pin::pin!(executor.interrupt_disconnected_turn(
                spy.clone(),
                req.session_id,
                guard,
                run
            ));
            if full {
                // On the current-thread runtime these slots stay occupied until we yield.
                let mut tasks = executor.interrupt_tasks.lock().unwrap();
                for _ in 0..MAX_INTERRUPT_TASKS {
                    tasks.as_mut().unwrap().spawn(async {});
                }
                drop(tasks);
                assert!(rpc.as_mut().now_or_never().is_none());
            }
            let start = Instant::now();
            let mut shutdown = std::pin::pin!(executor.shutdown());
            assert!(
                tokio::time::timeout(
                    SHUTDOWN_TURN_GRACE_WINDOW + Duration::from_secs(1),
                    shutdown.as_mut()
                )
                .await
                .is_err()
            );
            assert!(executor.interrupt_tasks.lock().unwrap().is_none());
            if !full {
                // The admitted RPC only observes disconnect after shutdown took the set.
                assert!(rpc.as_mut().now_or_never().is_none());
            }
            assert_eq!(spy.interrupts.load(Ordering::SeqCst), 1);
            assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 1);
            if full {
                finish.send(()).unwrap();
                rpc.await;
                shutdown.await;
                assert!(start.elapsed() < INTERRUPT_DELIVERY_TIMEOUT);
            } else {
                shutdown.await;
                assert_eq!(start.elapsed(), INTERRUPT_DELIVERY_TIMEOUT);
                finish.send(()).unwrap();
                rpc.await;
            }
            assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_bounds_unacknowledged_interrupt_and_releases_turn() {
        assert_shutdown_interrupt_deadline(false).await;
        assert_shutdown_interrupt_deadline(true).await;
    }

    async fn assert_shutdown_interrupt_deadline(disconnect_first: bool) {
        let tmp = tempfile::tempdir().unwrap();
        let spy = Arc::new(UnresponsiveProvider::default());
        let provider = spy.clone();
        let executor = HostRuntimeExecutor::new(tmp.path().into())
            .with_custom_harness_factory(Arc::new(move |_| Some(provider.clone())));
        let (tx, _rx) = mpsc::channel(8);
        let (_closed, closed_rx) = watch::channel(false);
        let rpc = tokio::spawn(executor.clone().prepare_rpc(start_rpc(), tx, closed_rx));
        spy.started.notified().await;

        let start = Instant::now();
        if disconnect_first {
            executor.handle_tunnel_disconnect().await;
            assert_eq!(start.elapsed(), SHUTDOWN_TURN_GRACE_WINDOW);
        }
        executor.shutdown().await;
        assert_eq!(start.elapsed(), INTERRUPT_DELIVERY_TIMEOUT);
        assert_eq!(spy.interrupts.load(Ordering::SeqCst), 1);
        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
        assert!(executor.active_turns.lock().unwrap().is_empty());
        assert!(matches!(
            rpc.await.unwrap(),
            HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                ..
            }
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn stale_controls_cannot_reach_new_connection_and_ignored_interrupt_is_bounded() {
        let tmp = tempfile::tempdir().unwrap();
        let spy = Arc::new(UnresponsiveProvider::default());
        let provider = spy.clone();
        let executor = HostRuntimeExecutor::new(tmp.path().into())
            .with_custom_harness_factory(Arc::new(move |_| Some(provider.clone())));
        let req = turn_request();
        let old_id = executor.disconnect_epoch.load(Ordering::SeqCst);
        executor.handle_tunnel_disconnect().await;
        let (tx, _rx) = mpsc::channel(8);
        let (closed, closed_rx) = watch::channel(false);
        let task = tokio::spawn(executor.clone().prepare_rpc(start_rpc(), tx, closed_rx));
        spy.started.notified().await;

        // Simulate an old RPC that passed admission but was delayed before map lookup.
        for result in [
            executor
                .handle_turn_steer(old_id, &req.session_id, &req.turn_id, "stale")
                .await,
            executor
                .handle_turn_steer(
                    executor.disconnect_epoch.load(Ordering::SeqCst),
                    &ChatSessionId::new("cses_other").unwrap(),
                    &req.turn_id,
                    "wrong session",
                )
                .await,
            executor
                .handle_turn_interrupt(old_id, &req.session_id, &req.turn_id, "stale")
                .await,
        ] {
            assert!(matches!(
                result,
                HostRpcResult::Err {
                    code: HostRpcErrorCode::TurnNotRunning,
                    ..
                }
            ));
        }
        assert_eq!(spy.steers.load(Ordering::SeqCst), 0);
        assert_eq!(spy.interrupts.load(Ordering::SeqCst), 0);
        let start = tokio::time::Instant::now();
        closed.send_replace(true);
        assert!(matches!(
            task.await.unwrap(),
            HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                ..
            }
        ));
        assert_eq!(spy.interrupts.load(Ordering::SeqCst), 1);
        assert_eq!(start.elapsed(), SHUTDOWN_TURN_GRACE_WINDOW);
        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 1);
        tokio::time::timeout(
            INTERRUPT_DELIVERY_TIMEOUT + Duration::from_secs(1),
            executor.turns_drained_notify.notified(),
        )
        .await
        .unwrap();
        assert!(executor.active_turns.lock().unwrap().is_empty());
        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn closed_outbound_cancels_running_turn_and_releases_registration() {
        let tmp = tempfile::tempdir().unwrap();
        let provider = Arc::new(MockHarnessProvider::new(
            RuntimeKind::Codex,
            dispatch_server::runtime::HarnessCapabilities {
                supports_interrupt: true,
                ..Default::default()
            },
        ));
        provider.push_behavior(MockTurnBehavior::WaitForControl {
            initial_events: vec![],
            partial_text: "running".into(),
            max_wait: Duration::from_secs(30),
            new_handle: None,
        });
        let executor = HostRuntimeExecutor::new(tmp.path().into())
            .with_custom_harness_factory(Arc::new(move |_| Some(provider.clone())));
        let (tx, mut rx) = mpsc::channel(1);
        let exec = executor.clone();
        let task = tokio::spawn(async move { exec.handle_rpc(start_rpc(), tx).await });
        assert!(matches!(
            rx.recv().await,
            Some(TunnelFrame::TurnEvent { .. })
        ));
        drop(rx);
        let result = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            result,
            HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                retryable: true,
                ..
            }
        ));
        assert!(executor.active_turns.lock().unwrap().is_empty());
        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn stale_turn_guard_does_not_remove_replacement() {
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let req = turn_request();
        let register = || executor.reserve_turn(&req, 0);
        let old = register().unwrap();
        assert!(register().is_err());
        executor.active_turns.lock().unwrap().remove(&req.turn_id);
        let new = register().unwrap();
        assert!(new.lease.registration.id > old.lease.registration.id);
        drop(old);
        assert!(register().is_err());
        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 1);
        drop(new);
        assert!(executor.active_turns.lock().unwrap().is_empty());
        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tunnel_approval_bridge_interrupt_with_already_resolved_suppresses_duplicate_cancelled_event()
     {
        let (out_tx, mut out_rx) = mpsc::channel::<TunnelFrame>(16);
        let pending_registrations: PendingRegistrationMap = Arc::new(StdMutex::new(HashMap::new()));
        let pending_approvals: PendingApprovalMap = Arc::new(StdMutex::new(HashMap::new()));
        let pending_cancel_acks: PendingCancelAckMap = Arc::new(StdMutex::new(HashMap::new()));
        let card_to_approval: CardToApprovalMap = Arc::new(StdMutex::new(HashMap::new()));
        let card_server_claimed: CardServerClaimedMap = Arc::new(StdMutex::new(HashMap::new()));
        let turn_cards: Arc<StdMutex<Vec<DecisionCardId>>> = Arc::new(StdMutex::new(Vec::new()));

        let bridge = TunnelChatApprovalBridge {
            turn_id: ChatTurnId::new("cturn_remote_cancel").unwrap(),
            outbound_tx: out_tx,
            pending_registrations: Arc::clone(&pending_registrations),
            pending_approvals: Arc::clone(&pending_approvals),
            pending_cancel_acks: Arc::clone(&pending_cancel_acks),
            card_to_approval: Arc::clone(&card_to_approval),
            card_server_claimed: Arc::clone(&card_server_claimed),
            turn_cards: Arc::clone(&turn_cards),
        };

        // 1. Server responds `AlreadyResolved` to `TurnApprovalCancel` (owner already resolved
        //    concurrently with remote Interrupt): `take_waiter()` MUST return `false` so the
        //    harness emits ZERO duplicate `ApprovalResolved(cancelled)` events!
        let card1 = DecisionCardId::new("card_remote_already").unwrap();
        let card1_srv = card1.clone();
        let regs1 = Arc::clone(&pending_registrations);
        let acks1 = Arc::clone(&pending_cancel_acks);
        let appr1 = Arc::clone(&pending_approvals);
        let srv1 = tokio::spawn(async move {
            let approval_id = match out_rx.recv().await.expect("TurnApprovalRequest") {
                TunnelFrame::TurnApprovalRequest { approval_id, .. } => approval_id,
                other => panic!("expected TurnApprovalRequest, got {other:?}"),
            };
            regs1
                .lock()
                .unwrap()
                .remove(&approval_id)
                .unwrap()
                .send(Some(card1_srv))
                .unwrap();

            match out_rx.recv().await.expect("TurnApprovalCancel") {
                TunnelFrame::TurnApprovalCancel {
                    approval_id: cancel_id,
                    ..
                } => {
                    assert_eq!(cancel_id, approval_id);
                    acks1
                        .lock()
                        .unwrap()
                        .remove(&cancel_id)
                        .unwrap()
                        .send(CancelApprovalOutcome::AlreadyResolved)
                        .unwrap();
                }
                other => panic!("expected TurnApprovalCancel, got {other:?}"),
            }

            // Second approval: server responds `Cancelled`.
            let approval_id2 = match out_rx.recv().await.expect("TurnApprovalRequest 2") {
                TunnelFrame::TurnApprovalRequest { approval_id, .. } => approval_id,
                other => panic!("expected TurnApprovalRequest, got {other:?}"),
            };
            regs1
                .lock()
                .unwrap()
                .remove(&approval_id2)
                .unwrap()
                .send(Some(DecisionCardId::new("card_remote_cancelled").unwrap()))
                .unwrap();

            match out_rx.recv().await.expect("TurnApprovalCancel 2") {
                TunnelFrame::TurnApprovalCancel {
                    approval_id: cancel_id,
                    ..
                } => {
                    assert_eq!(cancel_id, approval_id2);
                    acks1
                        .lock()
                        .unwrap()
                        .remove(&cancel_id)
                        .unwrap()
                        .send(CancelApprovalOutcome::Cancelled)
                        .unwrap();
                }
                other => panic!("expected TurnApprovalCancel, got {other:?}"),
            }

            // Third approval: `timed_out` + authoritative `AlreadyResolved` ACK (even if host
            // drain exits before reading `TurnApprovalResponse`, `take_waiter()` must return false).
            let approval_id3 = match out_rx.recv().await.expect("TurnApprovalRequest 3") {
                TunnelFrame::TurnApprovalRequest { approval_id, .. } => approval_id,
                other => panic!("expected TurnApprovalRequest, got {other:?}"),
            };
            regs1
                .lock()
                .unwrap()
                .remove(&approval_id3)
                .unwrap()
                .send(Some(DecisionCardId::new("card_remote_to_already").unwrap()))
                .unwrap();

            match out_rx.recv().await.expect("TurnApprovalCancel 3") {
                TunnelFrame::TurnApprovalCancel {
                    approval_id: cancel_id,
                    resolution,
                    ..
                } => {
                    assert_eq!(cancel_id, approval_id3);
                    assert_eq!(resolution, "timed_out");
                    acks1
                        .lock()
                        .unwrap()
                        .remove(&cancel_id)
                        .unwrap()
                        .send(CancelApprovalOutcome::AlreadyResolved)
                        .unwrap();
                }
                other => panic!("expected TurnApprovalCancel, got {other:?}"),
            }

            // Fourth approval: `timed_out` + authoritative `Cancelled` ACK (server drain expired
            // and stole waiter -> host must emit `ApprovalResolved(timed_out)`).
            let approval_id4 = match out_rx.recv().await.expect("TurnApprovalRequest 4") {
                TunnelFrame::TurnApprovalRequest { approval_id, .. } => approval_id,
                other => panic!("expected TurnApprovalRequest, got {other:?}"),
            };
            regs1
                .lock()
                .unwrap()
                .remove(&approval_id4)
                .unwrap()
                .send(Some(
                    DecisionCardId::new("card_remote_to_cancelled").unwrap(),
                ))
                .unwrap();

            match out_rx.recv().await.expect("TurnApprovalCancel 4") {
                TunnelFrame::TurnApprovalCancel {
                    approval_id: cancel_id,
                    resolution,
                    ..
                } => {
                    assert_eq!(cancel_id, approval_id4);
                    assert_eq!(resolution, "timed_out");
                    acks1
                        .lock()
                        .unwrap()
                        .remove(&cancel_id)
                        .unwrap()
                        .send(CancelApprovalOutcome::Cancelled)
                        .unwrap();
                }
                other => panic!("expected TurnApprovalCancel, got {other:?}"),
            }

            // Fifth approval: `timed_out` + delivered `TurnApprovalResponse` before `AlreadyResolved` ACK.
            let approval_id5 = match out_rx.recv().await.expect("TurnApprovalRequest 5") {
                TunnelFrame::TurnApprovalRequest { approval_id, .. } => approval_id,
                other => panic!("expected TurnApprovalRequest, got {other:?}"),
            };
            let card5 = DecisionCardId::new("card_remote_to_delivered").unwrap();
            regs1
                .lock()
                .unwrap()
                .remove(&approval_id5)
                .unwrap()
                .send(Some(card5.clone()))
                .unwrap();

            match out_rx.recv().await.expect("TurnApprovalCancel 5") {
                TunnelFrame::TurnApprovalCancel {
                    approval_id: cancel_id,
                    resolution,
                    ..
                } => {
                    assert_eq!(cancel_id, approval_id5);
                    assert_eq!(resolution, "timed_out");
                    // Strict FIFO order: `TurnApprovalResponse` arrives BEFORE `TurnApprovalCancelAck`.
                    appr1
                        .lock()
                        .unwrap()
                        .remove(&approval_id5)
                        .unwrap()
                        .send(ChatApprovalDecision::Approved {
                            decision_card_id: card5,
                            resolution: "approved".to_string(),
                        })
                        .unwrap();
                    acks1
                        .lock()
                        .unwrap()
                        .remove(&cancel_id)
                        .unwrap()
                        .send(CancelApprovalOutcome::AlreadyResolved)
                        .unwrap();
                }
                other => panic!("expected TurnApprovalCancel, got {other:?}"),
            }
        });

        let mut p1 = bridge
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "Run tests 1".to_string(),
                repository: None,
            })
            .await
            .expect("pending 1");
        assert_eq!(p1.decision_card_id(), &card1);
        let outcome1 = bridge
            .cancel_approval(&card1, "cancelled", "turn interrupted")
            .await;
        assert_eq!(outcome1, CancelApprovalOutcome::AlreadyResolved);
        assert!(
            !p1.take_waiter(),
            "take_waiter must return false when server reported AlreadyResolved"
        );
        drop(p1);

        // 2. Server responds `Cancelled`: `take_waiter()` MUST return `true` so the harness emits
        //    `ApprovalResolved(cancelled)` cleanly!
        let mut p2 = bridge
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "Run tests 2".to_string(),
                repository: None,
            })
            .await
            .expect("pending 2");
        let card2 = p2.decision_card_id().clone();
        let outcome2 = bridge
            .cancel_approval(&card2, "cancelled", "turn interrupted")
            .await;
        assert_eq!(outcome2, CancelApprovalOutcome::Cancelled);
        assert!(
            p2.take_waiter(),
            "take_waiter must return true when server reported Cancelled"
        );
        drop(p2);

        // 3. `timed_out` + authoritative `AlreadyResolved` ACK (even if host drain exits before
        //    reading a response): `take_waiter()` MUST return `false` to prevent duplicate events!
        let mut p3 = bridge
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "Run tests 3".to_string(),
                repository: None,
            })
            .await
            .expect("pending 3");
        let card3 = p3.decision_card_id().clone();
        let outcome3 = bridge
            .cancel_approval(&card3, "timed_out", "approval timed out")
            .await;
        assert_eq!(outcome3, CancelApprovalOutcome::AlreadyResolved);
        assert!(
            !p3.take_waiter(),
            "timed_out + authoritative AlreadyResolved must return false from take_waiter"
        );
        drop(p3);

        // 4. `timed_out` + authoritative `Cancelled` ACK (server drain expired and stole waiter):
        //    `take_waiter()` MUST return `true` so host emits `ApprovalResolved(timed_out)` cleanly!
        let mut p4 = bridge
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "Run tests 4".to_string(),
                repository: None,
            })
            .await
            .expect("pending 4");
        let card4 = p4.decision_card_id().clone();
        let outcome4 = bridge
            .cancel_approval(&card4, "timed_out", "approval timed out")
            .await;
        assert_eq!(outcome4, CancelApprovalOutcome::Cancelled);
        assert!(
            p4.take_waiter(),
            "timed_out + authoritative Cancelled must return true from take_waiter"
        );
        drop(p4);

        // 5. `timed_out` + FIFO `TurnApprovalResponse` followed by `AlreadyResolved` ACK:
        //    receiver delivers decision AND `take_waiter()` returns `false`!
        let mut p5 = bridge
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "Run tests 5".to_string(),
                repository: None,
            })
            .await
            .expect("pending 5");
        let card5 = p5.decision_card_id().clone();
        let outcome5 = bridge
            .cancel_approval(&card5, "timed_out", "approval timed out")
            .await;
        assert_eq!(outcome5, CancelApprovalOutcome::AlreadyResolved);
        let dec5 = p5
            .receiver_mut()
            .await
            .expect("delivered TurnApprovalResponse");
        assert!(dec5.is_approved());
        assert!(
            !p5.take_waiter(),
            "timed_out + delivered TurnApprovalResponse must return false from take_waiter"
        );
        drop(p5);

        srv1.await.unwrap();
        assert!(pending_approvals.lock().unwrap().is_empty());
        assert!(card_to_approval.lock().unwrap().is_empty());
        assert!(card_server_claimed.lock().unwrap().is_empty());
    }

    struct SpyCachedProvider {
        evict_all_calls: Arc<AtomicUsize>,
        eviction_gate: Option<Arc<Notify>>,
        on_evict_all: Option<Arc<dyn Fn() + Send + Sync>>,
    }

    impl SpyCachedProvider {
        fn new(evict_all_calls: Arc<AtomicUsize>) -> Self {
            Self {
                evict_all_calls,
                eviction_gate: None,
                on_evict_all: None,
            }
        }
    }

    #[async_trait]
    impl HarnessProvider for SpyCachedProvider {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Antigravity
        }

        fn descriptor(&self) -> dispatch_server::runtime::HarnessProviderDescriptor {
            dispatch_server::runtime::HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Antigravity,
                provider_id: "spy-host-acp".to_string(),
                display_name: "Spy Host ACP".to_string(),
                configured: true,
                models: vec![],
                capabilities: dispatch_server::runtime::HarnessCapabilities::default(),
            }
        }

        async fn run_turn(
            &self,
            _req: ChatProviderTurnRequest,
            _event_tx: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<dispatch_server::runtime::ChatProviderTurnOutput, ChatProviderError> {
            Err(ChatProviderError::Unconfigured)
        }

        async fn steer_turn(
            &self,
            _session_id: &ChatSessionId,
            _turn_id: &ChatTurnId,
            _guidance: &str,
        ) -> Result<(), ChatProviderError> {
            Err(ChatProviderError::TurnNotRunning)
        }

        async fn interrupt_turn(
            &self,
            _session_id: &ChatSessionId,
            _turn_id: &ChatTurnId,
            _reason: &str,
        ) -> Result<(), ChatProviderError> {
            Err(ChatProviderError::TurnNotRunning)
        }

        async fn evict_all_sessions(&self) {
            if let Some(gate) = &self.eviction_gate {
                gate.notified().await;
            }
            self.evict_all_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(ref hook) = self.on_evict_all {
                hook();
            }
        }
    }

    fn cache_gated_acp_provider(
        executor: &HostRuntimeExecutor,
        agent_id: &AgentId,
    ) -> (Arc<Notify>, Arc<AtomicUsize>) {
        let gate = Arc::new(Notify::new());
        let evictions = Arc::new(AtomicUsize::new(0));
        executor.cached_providers.lock().unwrap().entries.insert(
            agent_id.clone(),
            CachedAgentAcpProvider {
                fingerprint: AgentAcpProviderFingerprint {
                    runtime_kind: RuntimeKind::Antigravity,
                    mode: MODE_LOCAL_ACP.into(),
                    binary: "agy".into(),
                },
                provider: Arc::new(SpyCachedProvider {
                    eviction_gate: Some(gate.clone()),
                    ..SpyCachedProvider::new(evictions.clone())
                }),
            },
        );
        (gate, evictions)
    }

    #[tokio::test]
    async fn superseded_fingerprint_cannot_finish_checkout_or_evict_new_pool() {
        use futures_util::FutureExt;
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let agent = turn_request().agent_id;
        let (gate, _) = cache_gated_acp_provider(&executor, &agent);
        let mut stale = executor.snapshot_provider_epochs(&agent).unwrap();
        let mut first = stale;
        let fingerprint = |binary: &str| AgentAcpProviderFingerprint {
            runtime_kind: RuntimeKind::Antigravity,
            mode: MODE_LOCAL_ACP.into(),
            binary: binary.into(),
        };
        let provider = || Arc::new(SpyCachedProvider::new(Arc::new(AtomicUsize::new(0))));
        let mut pending = std::pin::pin!(executor.cache_agent_acp_provider(
            &agent,
            &mut first,
            fingerprint("first"),
            provider()
        ));
        assert!(pending.as_mut().now_or_never().is_none());
        let mut latest = executor.snapshot_provider_epochs(&agent).unwrap();
        executor
            .cache_agent_acp_provider(&agent, &mut latest, fingerprint("latest"), provider())
            .await
            .unwrap();
        gate.notify_one();
        assert!(pending.await.is_err());
        assert!(
            executor
                .remove_cached_provider_for_agent(&agent, &mut stale, ProviderMode::Uncached)
                .await
                .is_err()
        );
        assert_eq!(
            executor.cached_providers.lock().unwrap().entries[&agent].fingerprint,
            fingerprint("latest")
        );
    }

    #[tokio::test]
    async fn shutdown_waits_for_agent_runtime_cache_eviction() {
        use futures_util::FutureExt;

        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let agent_id = turn_request().agent_id;
        let (gate, evictions) = cache_gated_acp_provider(&executor, &agent_id);

        let mut eviction = std::pin::pin!(executor.evict_agent_runtime_caches(&agent_id));
        assert!(eviction.as_mut().now_or_never().is_none());
        {
            let cache = executor.cached_providers.lock().unwrap();
            assert!(cache.entries.is_empty());
            assert_eq!(cache.teardown_tasks.len(), 1);
        }

        let mut shutdown = std::pin::pin!(executor.shutdown());
        assert!(shutdown.as_mut().now_or_never().is_none());
        gate.notify_one();
        tokio::time::timeout(Duration::from_secs(2), shutdown)
            .await
            .unwrap();
        assert_eq!(evictions.load(Ordering::SeqCst), 1);
        assert!(eviction.now_or_never().is_some());
    }

    #[tokio::test]
    async fn cancelled_resolution_leaves_displaced_runtimes_for_shutdown_to_drain() {
        use dispatch_server::runtime::ManagedCodexProcess;
        use futures_util::FutureExt;

        struct TestCodex;
        impl ManagedCodexProcess for TestCodex {
            fn ws_url(&self) -> &str {
                "ws://127.0.0.1:43210"
            }
            fn is_alive(&self) -> bool {
                true
            }
            fn terminate(&self) {}
        }
        #[async_trait]
        impl ManagedCodexTransport for TestCodex {
            async fn spawn(
                &self,
                _: &ManagedCodexConfig,
            ) -> Result<Box<dyn ManagedCodexProcess>, ChatProviderError> {
                Ok(Box::new(TestCodex))
            }
        }

        for compact in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let mut req = turn_request();
            let executor = HostRuntimeExecutor::new(tmp.path().into())
                .with_codex_transport(Arc::new(TestCodex));
            executor.resolve_provider_for_turn(&req).await.unwrap();
            let supervisor = executor.managed_codex_agents.lock().unwrap()[&req.agent_id].clone();
            supervisor.ensure_provider().await.unwrap();
            assert_eq!(supervisor.current_port(), Some(43210));

            // Displace both entries and hold ACP eviction open across cancellation.
            let (gate, evictions) = cache_gated_acp_provider(&executor, &req.agent_id);
            let mock = Arc::new(MockHarnessProvider::new(
                RuntimeKind::Codex,
                Default::default(),
            ));
            let executor =
                executor.with_custom_harness_factory(Arc::new(move |_| Some(mock.clone())));
            req.mode = MODE_EXTERNAL_WS.into();
            let request = if compact {
                HostRpcRequest::SessionNativeCompact {
                    org_id: req.org_id,
                    session_id: req.session_id,
                    agent_id: req.agent_id,
                    runtime_kind: req.runtime_kind,
                    mode: req.mode,
                    binary_path: None,
                    ws_url: None,
                    api_base_url: None,
                    api_secret: None,
                    existing_handle: serde_json::json!({}),
                    timeout_ms: req.timeout_ms,
                }
            } else {
                HostRpcRequest::TurnStart { req: Box::new(req) }
            };
            let (tx, _rx) = mpsc::channel(1);
            let (closed, closed_rx) = watch::channel(false);
            let mut rpc = std::pin::pin!(executor.clone().prepare_rpc(request, tx, closed_rx));
            assert!(rpc.as_mut().now_or_never().is_none());
            assert!(executor.managed_codex_agents.lock().unwrap().is_empty());
            closed.send_replace(true);
            assert!(matches!(
                rpc.now_or_never(),
                Some(HostRpcResult::Err {
                    code: HostRpcErrorCode::Unavailable,
                    ..
                })
            ));

            let mut shutdown = std::pin::pin!(executor.shutdown());
            assert!(shutdown.as_mut().now_or_never().is_none());
            tokio::time::timeout(Duration::from_secs(2), async {
                while !executor.active_managed_ports.lock().unwrap().is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("managed port must be released while ACP eviction is blocked");
            gate.notify_one();
            tokio::time::timeout(Duration::from_secs(2), shutdown)
                .await
                .unwrap();
            assert_eq!(evictions.load(Ordering::SeqCst), 1);
            assert!(supervisor.current_port().is_none());
            assert!(executor.active_managed_ports.lock().unwrap().is_empty());
        }
    }

    struct LogoutHookCliTransport {
        on_logout: Arc<dyn Fn() + Send + Sync>,
    }

    #[async_trait]
    impl ProviderCliTransport for LogoutHookCliTransport {
        fn binary_exists(&self, _binary: &str) -> bool {
            true
        }

        async fn run_command(
            &self,
            _spec: dispatch_server::runtime::CliCommandSpec,
        ) -> Result<dispatch_server::runtime::CliCommandOutput, ProviderAuthError> {
            (self.on_logout)();
            Ok(dispatch_server::runtime::CliCommandOutput {
                exit_code: Some(0),
                stdout: "logged out".to_string(),
                stderr: String::new(),
            })
        }

        async fn spawn_login(
            &self,
            _spec: dispatch_server::runtime::CliLoginSpec,
        ) -> Result<Box<dyn dispatch_server::runtime::ProviderAuthProcess>, ProviderAuthError>
        {
            Err(ProviderAuthError::CommandFailed(
                "not used in test".to_string(),
            ))
        }
    }

    #[tokio::test]
    async fn provider_cache_generation_fence_and_post_logout_re_eviction() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let agent_id = AgentId::new("agt_fence_1").unwrap();
        let fp_a = AgentAcpProviderFingerprint {
            runtime_kind: RuntimeKind::Antigravity,
            mode: MODE_LOCAL_ACP.to_string(),
            binary: "agy".to_string(),
        };
        let fp_b = AgentAcpProviderFingerprint {
            runtime_kind: RuntimeKind::Antigravity,
            mode: MODE_LOCAL_ACP.to_string(),
            binary: "/custom/agy".to_string(),
        };

        let mid_logout_evictions = Arc::new(AtomicUsize::new(0));
        let mid_logout_provider: Arc<dyn HarnessProvider> =
            Arc::new(SpyCachedProvider::new(Arc::clone(&mid_logout_evictions)));
        let mid_logout_slot: Arc<StdMutex<Option<CachedProviderMap>>> =
            Arc::new(StdMutex::new(None));
        type ManagedCodexMap = Arc<StdMutex<HashMap<AgentId, Arc<ManagedCodexSupervisor>>>>;
        let codex_slot: Arc<StdMutex<Option<ManagedCodexMap>>> = Arc::new(StdMutex::new(None));
        let slot_for_hook = Arc::clone(&mid_logout_slot);
        let codex_for_hook = Arc::clone(&codex_slot);
        let aid_for_hook = agent_id.clone();
        let fp_for_hook = fp_a.clone();
        let provider_for_hook = Arc::clone(&mid_logout_provider);

        let transport = Arc::new(LogoutHookCliTransport {
            on_logout: Arc::new(move || {
                // Simulate concurrent turns populating `cached_providers` & `managed_codex_agents`
                // while CLI logout runs.
                if let Some(map) = slot_for_hook.lock().unwrap().as_ref() {
                    map.lock().unwrap().entries.insert(
                        aid_for_hook.clone(),
                        CachedAgentAcpProvider {
                            fingerprint: fp_for_hook.clone(),
                            provider: Arc::clone(&provider_for_hook),
                        },
                    );
                }
                if let Some(codex_map) = codex_for_hook.lock().unwrap().as_ref() {
                    let sup = Arc::new(ManagedCodexSupervisor::new(ManagedCodexConfig::default()));
                    codex_map.lock().unwrap().insert(aid_for_hook.clone(), sup);
                }
            }),
        });
        let auth_mgr = Arc::new(ProviderAuthManager::with_transport(
            transport,
            Duration::from_secs(5),
        ));
        let executor =
            HostRuntimeExecutor::new(tmp.path().to_path_buf()).with_auth_manager(auth_mgr);
        *mid_logout_slot.lock().unwrap() = Some(Arc::clone(&executor.cached_providers));
        *codex_slot.lock().unwrap() = Some(Arc::clone(&executor.managed_codex_agents));

        // 1. Concurrent insert with the same fingerprint reuses the existing entry without
        //    overwriting it.
        let mut initial = executor
            .snapshot_provider_epochs(&agent_id)
            .expect("not shutting down");
        let pre_logout_evictions = Arc::new(AtomicUsize::new(0));
        let pre_provider: Arc<dyn HarnessProvider> =
            Arc::new(SpyCachedProvider::new(Arc::clone(&pre_logout_evictions)));
        let inserted = executor
            .cache_agent_acp_provider(
                &agent_id,
                &mut initial,
                fp_a.clone(),
                Arc::clone(&pre_provider),
            )
            .await
            .expect("initial insert succeeds");
        assert!(Arc::ptr_eq(&inserted, &pre_provider));

        let racing_provider: Arc<dyn HarnessProvider> =
            Arc::new(SpyCachedProvider::new(Arc::new(AtomicUsize::new(0))));
        let reused = executor
            .cache_agent_acp_provider(
                &agent_id,
                &mut initial,
                fp_a.clone(),
                Arc::clone(&racing_provider),
            )
            .await
            .expect("same-fingerprint concurrent insert reuses existing");
        assert!(
            Arc::ptr_eq(&reused, &pre_provider),
            "concurrent insert must return Arc::clone(&existing) instead of overwriting"
        );

        // 2. `handle_auth_logout` bumps the agent epoch and evicts BEFORE logout AND re-evicts +
        //    bumps a second time AFTER logout completes (catching both ACP and managed Codex
        //    entries inserted mid-logout).
        let res = executor
            .handle_auth_logout(&agent_id, RuntimeKind::Antigravity, None)
            .await;
        assert!(matches!(
            res,
            HostRpcResult::Ok {
                payload: HostRpcResponse::AuthLogout {
                    signed_out: true,
                    ..
                }
            }
        ));
        assert_eq!(
            pre_logout_evictions.load(Ordering::SeqCst),
            1,
            "pre-logout provider must be evicted before CLI logout"
        );
        assert_eq!(
            mid_logout_evictions.load(Ordering::SeqCst),
            1,
            "provider inserted during logout must be evicted by post-logout pass"
        );
        assert!(
            executor.managed_codex_agents.lock().unwrap().is_empty(),
            "post-logout pass must re-remove and shut down managed Codex supervisors inserted mid-logout"
        );
        let post_logout = executor
            .snapshot_provider_epochs(&agent_id)
            .expect("not shutting down");
        assert_eq!(
            post_logout.snapshot.epochs.agent,
            initial.snapshot.epochs.agent + 2,
            "handle_auth_logout must bump agent epoch both before and after logout"
        );
        assert!(executor.cached_providers.lock().unwrap().entries.is_empty());

        // 3. Stale snapshot taken before logout fails closed with retryable `Unavailable` and
        //    does NOT insert into `entries`.
        let stale_err = executor
            .cache_agent_acp_provider(
                &agent_id,
                &mut initial,
                fp_a.clone(),
                Arc::clone(&racing_provider),
            )
            .await
            .err()
            .expect("stale agent epoch must fail closed");
        assert_eq!(stale_err.code, HostRpcErrorCode::Unavailable);
        assert!(
            stale_err.retryable,
            "epoch mismatch error must be retryable"
        );
        assert!(executor.cached_providers.lock().unwrap().entries.is_empty());

        // 4. Fingerprint displacement awaits `old.evict_all_sessions()` and fails closed if an epoch
        //    change happens during displacement teardown.
        let mut displacement = executor
            .snapshot_provider_epochs(&agent_id)
            .expect("not shutting down");
        let displaced_evictions = Arc::new(AtomicUsize::new(0));
        let cache_for_race = Arc::clone(&executor.cached_providers);
        let aid_for_race = agent_id.clone();
        let displaced_provider: Arc<dyn HarnessProvider> = Arc::new(SpyCachedProvider {
            evict_all_calls: Arc::clone(&displaced_evictions),
            eviction_gate: None,
            on_evict_all: Some(Arc::new(move || {
                let mut cache = cache_for_race.lock().unwrap();
                let epochs = cache.epochs.entry(aid_for_race.clone()).or_default();
                epochs.agent = advance(epochs.agent);
            })),
        });
        executor
            .cache_agent_acp_provider(
                &agent_id,
                &mut displacement,
                fp_a.clone(),
                displaced_provider,
            )
            .await
            .expect("seed before displacement race");
        let race_err = executor
            .cache_agent_acp_provider(
                &agent_id,
                &mut displacement,
                fp_b,
                Arc::clone(&racing_provider),
            )
            .await
            .err()
            .expect("epoch change during displacement teardown must fail closed");
        assert_eq!(race_err.code, HostRpcErrorCode::Unavailable);
        assert!(race_err.retryable);
        assert_eq!(displaced_evictions.load(Ordering::SeqCst), 1);

        // 5. Invalid/unconfigured non-ACP requests do NOT evict an existing cached ACP entry,
        //    while a valid uncached mode (`CursorCloud` `MODE_CLOUD_API`) evicts any cached ACP
        //    entry, bumps the ACP epoch so a racing ACP resolve cannot repopulate it, and
        //    does NOT insert into `cached_providers`.
        let mut switch = executor
            .snapshot_provider_epochs(&agent_id)
            .expect("not shutting down");
        let mode_switch_evictions = Arc::new(AtomicUsize::new(0));
        let mode_switch_provider: Arc<dyn HarnessProvider> =
            Arc::new(SpyCachedProvider::new(Arc::clone(&mode_switch_evictions)));
        executor
            .cache_agent_acp_provider(&agent_id, &mut switch, fp_a.clone(), mode_switch_provider)
            .await
            .expect("seed before mode switch");
        let base_req = |runtime_kind: RuntimeKind, mode: &str, api_secret: Option<String>| {
            RemoteTurnStartPayload {
                org_id: OrgId::new("org_switch").unwrap(),
                session_id: ChatSessionId::new("chat_switch").unwrap(),
                turn_id: ChatTurnId::new("cturn_switch").unwrap(),
                turn_seq: 1,
                agent_id: agent_id.clone(),
                agent_name: "Switcher".to_string(),
                agent_role: "Engineer".to_string(),
                runtime_kind,
                mode: mode.to_string(),
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret,
                model: None,
                profile: None,
                prompt: "hi".to_string(),
                workspace_context: String::new(),
                history: vec![],
                effective_autonomy: dispatch_core::ChatAutonomyMode::PlanReadOnly,
                working_directory: None,
                repository: None,
                base_ref: None,
                existing_handle: None,
                mcp_bridge: None,
                timeout_ms: 5_000,
                approval_timeout_ms: None,
            }
        };
        assert!(
            executor
                .resolve_provider_for_turn(&base_req(
                    RuntimeKind::CursorCloud,
                    MODE_CLOUD_API,
                    None
                ))
                .await
                .is_err()
        );
        assert!(
            executor
                .resolve_provider_for_turn(&base_req(
                    RuntimeKind::CursorCloud,
                    "unsupported_mode",
                    None
                ))
                .await
                .is_err()
        );
        assert_eq!(
            mode_switch_evictions.load(Ordering::SeqCst),
            0,
            "invalid/unconfigured non-ACP requests must not evict cached ACP entry"
        );
        assert!(
            executor
                .cached_providers
                .lock()
                .unwrap()
                .entries
                .contains_key(&agent_id)
        );
        let _ = executor
            .resolve_provider_for_turn(&base_req(
                RuntimeKind::CursorCloud,
                MODE_CLOUD_API,
                Some("sk_test_dummy".to_string()),
            ))
            .await
            .expect("cloud_api resolves without caching");
        assert_eq!(mode_switch_evictions.load(Ordering::SeqCst), 1);
        assert!(executor.cached_providers.lock().unwrap().entries.is_empty());
        let stale_acp_err = executor
            .cache_agent_acp_provider(
                &agent_id,
                &mut switch,
                fp_a.clone(),
                Arc::clone(&racing_provider),
            )
            .await
            .err()
            .expect("in-flight ACP turn must not repopulate cache after non-ACP mode switch");
        assert_eq!(stale_acp_err.code, HostRpcErrorCode::Unavailable);
        assert!(stale_acp_err.retryable);
        assert!(executor.cached_providers.lock().unwrap().entries.is_empty());

        // Stale epochs passed to `remove_cached_provider_for_agent` fail closed without bumping
        // the ACP epoch or evicting a newer cached entry.
        let mut fresh = executor
            .snapshot_provider_epochs(&agent_id)
            .expect("not shutting down");
        let fresh_evictions = Arc::new(AtomicUsize::new(0));
        let fresh_provider: Arc<dyn HarnessProvider> =
            Arc::new(SpyCachedProvider::new(Arc::clone(&fresh_evictions)));
        executor
            .cache_agent_acp_provider(&agent_id, &mut fresh, fp_a.clone(), fresh_provider)
            .await
            .expect("seed before stale remove check");
        let mut stale = fresh;
        stale.snapshot.epochs.agent -= 1;
        let stale_remove_err = executor
            .remove_cached_provider_for_agent(&agent_id, &mut stale, ProviderMode::Uncached)
            .await
            .expect_err("stale remove_cached_provider_for_agent must fail closed");
        assert_eq!(stale_remove_err.code, HostRpcErrorCode::Unavailable);
        assert!(stale_remove_err.retryable);
        assert_eq!(fresh_evictions.load(Ordering::SeqCst), 0);
        assert!(
            executor
                .cached_providers
                .lock()
                .unwrap()
                .entries
                .contains_key(&agent_id)
        );
        assert_eq!(
            executor.cached_providers.lock().unwrap().epochs[&agent_id].acp,
            fresh.snapshot.epochs.acp,
            "stale remove_cached_provider_for_agent must not bump the ACP epoch"
        );
        executor.evict_agent_runtime_caches(&agent_id).await;
        assert_eq!(fresh_evictions.load(Ordering::SeqCst), 1);

        // 5b. `MODE_MANAGED_LOCAL` preserves its pooled Codex supervisor without bumping
        //     the Codex epoch, while switching to `MODE_CLOUD_API` or `MODE_LOCAL_ACP`
        //     (insert, cache hit, and lookup hit) evicts any stale `managed_codex_agents` entry
        //     and bumps the Codex epoch to fence racing `MODE_MANAGED_LOCAL` resolutions.
        let pre_codex = executor
            .snapshot_provider_epochs(&agent_id)
            .expect("not shutting down");
        let _ = executor
            .resolve_provider_for_turn(&base_req(RuntimeKind::Codex, MODE_MANAGED_LOCAL, None))
            .await
            .expect("first MODE_MANAGED_LOCAL resolve succeeds");
        let first_sup = Arc::clone(
            executor
                .managed_codex_agents
                .lock()
                .unwrap()
                .get(&agent_id)
                .expect("managed Codex supervisor pooled"),
        );
        let _ = executor
            .resolve_provider_for_turn(&base_req(RuntimeKind::Codex, MODE_MANAGED_LOCAL, None))
            .await
            .expect("second MODE_MANAGED_LOCAL resolve reuses pooled supervisor");
        let second_sup = Arc::clone(
            executor
                .managed_codex_agents
                .lock()
                .unwrap()
                .get(&agent_id)
                .expect("managed Codex supervisor still pooled"),
        );
        assert!(
            Arc::ptr_eq(&first_sup, &second_sup),
            "MODE_MANAGED_LOCAL must keep its pooled Codex supervisor intact"
        );
        let mut codex = executor
            .snapshot_provider_epochs(&agent_id)
            .expect("not shutting down");
        assert_eq!(
            codex.snapshot.epochs.codex, pre_codex.snapshot.epochs.codex,
            "same-mode MODE_MANAGED_LOCAL turns must not bump the Codex epoch"
        );
        let _ = executor
            .resolve_provider_for_turn(&base_req(
                RuntimeKind::CursorCloud,
                MODE_CLOUD_API,
                Some("sk_test_dummy".to_string()),
            ))
            .await
            .expect("MODE_CLOUD_API switch succeeds");
        assert!(
            executor.managed_codex_agents.lock().unwrap().is_empty(),
            "switching to MODE_CLOUD_API must evict stale managed_codex_agents entry"
        );
        let after_cloud = executor
            .snapshot_provider_epochs(&agent_id)
            .expect("not shutting down");
        assert_eq!(
            after_cloud.snapshot.epochs.codex,
            codex.snapshot.epochs.codex + 1,
            "switching to MODE_CLOUD_API must bump the Codex epoch"
        );
        assert!(
            executor
                .remove_cached_provider_for_agent(
                    &agent_id,
                    &mut codex, ProviderMode::ManagedCodex,
                )
                .await
                .is_err(),
            "stale MODE_MANAGED_LOCAL codex_mode_epoch must fail closed"
        );
        assert_eq!(
            executor
                .snapshot_provider_epochs(&agent_id)
                .expect("not shutting down")
                .snapshot
                .epochs
                .acp,
            after_cloud.snapshot.epochs.acp,
            "stale MODE_MANAGED_LOCAL check must not bump the ACP epoch"
        );
        executor
            .managed_codex_agents
            .lock()
            .unwrap()
            .insert(agent_id.clone(), Arc::clone(&first_sup));
        let mut acp = executor
            .snapshot_provider_epochs(&agent_id)
            .expect("not shutting down");
        let ep_c4 = acp.snapshot.epochs.codex;
        executor
            .cache_agent_acp_provider(
                &agent_id,
                &mut acp,
                fp_a.clone(),
                Arc::clone(&racing_provider),
            )
            .await
            .expect("ACP insert evicts stale managed Codex supervisor");
        assert!(
            executor.managed_codex_agents.lock().unwrap().is_empty(),
            "cache_agent_acp_provider insert must evict stale managed_codex_agents entry"
        );
        assert_eq!(
            executor
                .snapshot_provider_epochs(&agent_id)
                .unwrap()
                .snapshot
                .epochs
                .codex,
            ep_c4 + 1,
            "cache_agent_acp_provider insert must bump the Codex epoch"
        );
        executor
            .managed_codex_agents
            .lock()
            .unwrap()
            .insert(agent_id.clone(), Arc::clone(&first_sup));
        executor
            .cache_agent_acp_provider(
                &agent_id,
                &mut acp,
                fp_a.clone(),
                Arc::clone(&racing_provider),
            )
            .await
            .expect("ACP cache hit evicts stale managed Codex supervisor");
        assert!(
            executor.managed_codex_agents.lock().unwrap().is_empty(),
            "cache_agent_acp_provider cache hit must evict stale managed_codex_agents entry"
        );
        assert_eq!(
            executor
                .snapshot_provider_epochs(&agent_id)
                .unwrap()
                .snapshot
                .epochs
                .codex,
            ep_c4 + 2,
            "cache_agent_acp_provider hit must bump the Codex epoch"
        );
        executor
            .managed_codex_agents
            .lock()
            .unwrap()
            .insert(agent_id.clone(), Arc::clone(&first_sup));
        assert!(
            executor
                .lookup_cached_agent_acp_provider(&agent_id, &mut acp, &fp_a)
                .await
                .expect("ACP lookup hit succeeds")
                .is_some()
        );
        assert!(
            executor.managed_codex_agents.lock().unwrap().is_empty(),
            "lookup_cached_agent_acp_provider hit must evict stale managed_codex_agents entry"
        );
        assert_eq!(
            executor
                .snapshot_provider_epochs(&agent_id)
                .unwrap()
                .snapshot
                .epochs
                .codex,
            ep_c4 + 3,
            "lookup_cached_agent_acp_provider hit must bump the Codex epoch"
        );
        executor.evict_agent_runtime_caches(&agent_id).await;

        // 6. `shutdown()` sets sticky `shutting_down`, bumps `shutdown_epoch`, drains all entries,
        //    awaits `evict_all_sessions`, and fails closed for both pre-shutdown AND post-shutdown
        //    calls.
        let mut shutdown = executor
            .snapshot_provider_epochs(&agent_id)
            .expect("not shutting down");
        let shutdown_evictions = Arc::new(AtomicUsize::new(0));
        let shutdown_provider: Arc<dyn HarnessProvider> =
            Arc::new(SpyCachedProvider::new(Arc::clone(&shutdown_evictions)));
        executor
            .cache_agent_acp_provider(&agent_id, &mut shutdown, fp_a.clone(), shutdown_provider)
            .await
            .expect("fresh epoch insert succeeds");

        executor.shutdown().await;
        assert_eq!(shutdown_evictions.load(Ordering::SeqCst), 1);
        assert!(executor.cached_providers.lock().unwrap().entries.is_empty());
        assert!(executor.snapshot_provider_epochs(&agent_id).is_err());

        shutdown.snapshot =
            executor.provider_epochs(&executor.cached_providers.lock().unwrap(), &agent_id);
        let post_shutdown_err = executor
            .cache_agent_acp_provider(&agent_id, &mut shutdown, fp_a, racing_provider)
            .await
            .err()
            .expect("sticky shutting_down must fail closed even with fresh shutdown_epoch");
        assert_eq!(post_shutdown_err.code, HostRpcErrorCode::Unavailable);
        assert_eq!(post_shutdown_err.message, "dispatch-host is shutting down");
        assert!(post_shutdown_err.retryable);
        assert!(executor.cached_providers.lock().unwrap().entries.is_empty());

        let codex_after_shutdown = executor
            .resolve_provider_for_turn(&base_req(RuntimeKind::Codex, MODE_MANAGED_LOCAL, None))
            .await
            .err()
            .expect("Codex MODE_MANAGED_LOCAL must fail closed after shutdown");
        assert_eq!(codex_after_shutdown.code, HostRpcErrorCode::Unavailable);
        assert!(codex_after_shutdown.retryable);
        assert!(executor.managed_codex_agents.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn shutdown_fences_and_drains_in_flight_native_compaction_and_rejects_late_requests() {
        use dispatch_server::runtime::{
            ChatProviderTurnOutput, ChatSessionCompactOutput, HarnessCapabilities,
            HarnessProviderDescriptor,
        };

        struct BlockingCompactProvider {
            entered: Arc<Notify>,
            dropped: Arc<AtomicBool>,
            compact_calls: Arc<AtomicUsize>,
        }

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        #[async_trait]
        impl HarnessProvider for BlockingCompactProvider {
            fn runtime_kind(&self) -> RuntimeKind {
                RuntimeKind::Codex
            }

            fn descriptor(&self) -> HarnessProviderDescriptor {
                HarnessProviderDescriptor {
                    runtime_kind: RuntimeKind::Codex,
                    provider_id: "blocking_compact_test".to_string(),
                    display_name: "Blocking Compact Test".to_string(),
                    configured: true,
                    models: Vec::new(),
                    capabilities: HarnessCapabilities {
                        supports_streaming: true,
                        supports_session_resume: true,
                        supports_mcp: true,
                        supports_steer: true,
                        supports_interrupt: true,
                        supports_worktree_edits: true,
                        supports_native_compact: true,
                    },
                }
            }

            async fn run_turn(
                &self,
                _req: ChatProviderTurnRequest,
                _event_tx: mpsc::Sender<ChatTurnEvent>,
            ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
                Ok(ChatProviderTurnOutput {
                    new_handle: None,
                    final_text: Some("ok".to_string()),
                    model: None,
                    interrupted: false,
                })
            }

            async fn steer_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _guidance: &str,
            ) -> Result<(), ChatProviderError> {
                Ok(())
            }

            async fn interrupt_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _reason: &str,
            ) -> Result<(), ChatProviderError> {
                Ok(())
            }

            async fn compact_session(
                &self,
                _req: ChatSessionCompactRequest,
            ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
                self.compact_calls.fetch_add(1, Ordering::SeqCst);
                let _drop_flag = DropFlag(Arc::clone(&self.dropped));
                self.entered.notify_waiters();
                std::future::pending::<()>().await;
                unreachable!()
            }
        }

        let tmp = tempfile::tempdir().expect("tempdir");
        let entered = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let compact_calls = Arc::new(AtomicUsize::new(0));
        let provider: Arc<dyn HarnessProvider> = Arc::new(BlockingCompactProvider {
            entered: Arc::clone(&entered),
            dropped: Arc::clone(&dropped),
            compact_calls: Arc::clone(&compact_calls),
        });
        let provider_for_factory = Arc::clone(&provider);

        let executor = HostRuntimeExecutor::new(tmp.path().to_path_buf())
            .with_custom_harness_factory(Arc::new(move |_| {
                Some(Arc::clone(&provider_for_factory))
            }));

        let org_id = OrgId::new("org_exec_cmp_sd").unwrap();
        let session_id = ChatSessionId::new("cses_exec_cmp_sd").unwrap();
        let agent_id = AgentId::new("agent_exec_cmp_sd").unwrap();

        let (out_tx, _out_rx) = mpsc::channel(8);
        let exec_in_flight = executor.clone();
        let org_in_flight = org_id.clone();
        let sess_in_flight = session_id.clone();
        let agent_in_flight = agent_id.clone();
        let in_flight = tokio::spawn(async move {
            exec_in_flight
                .handle_rpc(
                    HostRpcRequest::SessionNativeCompact {
                        org_id: org_in_flight,
                        session_id: sess_in_flight,
                        agent_id: agent_in_flight,
                        runtime_kind: RuntimeKind::Codex,
                        mode: MODE_MANAGED_LOCAL.to_string(),
                        binary_path: None,
                        ws_url: None,
                        api_base_url: None,
                        api_secret: None,
                        existing_handle: serde_json::json!({ "thread_id": "thr_sd_1" }),
                        timeout_ms: 30_000,
                    },
                    out_tx,
                )
                .await
        });

        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("compact_session must enter before shutdown");
        assert_eq!(executor.active_compaction_count.load(Ordering::SeqCst), 1);

        // Initiate shutdown: MUST cancel and drain the in-flight compaction cleanly.
        tokio::time::timeout(Duration::from_secs(2), executor.shutdown())
            .await
            .expect("shutdown must drain in-flight compaction promptly");

        assert!(
            dropped.load(Ordering::SeqCst),
            "in-flight compact_session future must be cancelled/dropped before shutdown finishes"
        );
        assert_eq!(
            executor.active_compaction_count.load(Ordering::SeqCst),
            0,
            "active_compaction_count must return to 0 after shutdown drains"
        );
        match in_flight.await.expect("in-flight task joined") {
            HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                retryable: true,
                message,
                ..
            } => {
                assert!(
                    message.contains("shutting down"),
                    "unexpected shutdown message: {message}"
                );
            }
            other => panic!("expected retryable Unavailable shutdown error, got {other:?}"),
        }

        // Late compaction RPC after shutdown MUST be rejected immediately without calling provider!
        let (out_tx2, _out_rx2) = mpsc::channel(8);
        let late_res = executor
            .handle_rpc(
                HostRpcRequest::SessionNativeCompact {
                    org_id,
                    session_id,
                    agent_id,
                    runtime_kind: RuntimeKind::Codex,
                    mode: MODE_MANAGED_LOCAL.to_string(),
                    binary_path: None,
                    ws_url: None,
                    api_base_url: None,
                    api_secret: None,
                    existing_handle: serde_json::json!({ "thread_id": "thr_sd_2" }),
                    timeout_ms: 30_000,
                },
                out_tx2,
            )
            .await;
        match late_res {
            HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                retryable: true,
                message,
                ..
            } => {
                assert!(
                    message.contains("shutting down"),
                    "unexpected late shutdown message: {message}"
                );
            }
            other => panic!("expected late compaction to fail with Unavailable, got {other:?}"),
        }
        assert_eq!(
            compact_calls.load(Ordering::SeqCst),
            1,
            "late compaction after shutdown must NOT invoke provider.compact_session"
        );
    }

    #[tokio::test]
    async fn handle_rpc_session_native_compact_cancelled_by_tunnel_disconnect() {
        use dispatch_server::runtime::{
            ChatProviderTurnOutput, ChatSessionCompactOutput, HarnessCapabilities,
            HarnessProviderDescriptor,
        };

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        #[derive(Debug)]
        struct DisconnectTestCompactProvider {
            entered: Arc<Notify>,
            dropped: Arc<AtomicBool>,
            fail_first_only: Arc<AtomicBool>,
        }

        #[async_trait]
        impl HarnessProvider for DisconnectTestCompactProvider {
            fn runtime_kind(&self) -> RuntimeKind {
                RuntimeKind::Codex
            }

            fn descriptor(&self) -> HarnessProviderDescriptor {
                HarnessProviderDescriptor {
                    runtime_kind: RuntimeKind::Codex,
                    provider_id: "test-disconnect-compact".to_string(),
                    display_name: "Test Disconnect Compact".to_string(),
                    configured: true,
                    models: Vec::new(),
                    capabilities: HarnessCapabilities {
                        supports_streaming: true,
                        supports_session_resume: true,
                        supports_mcp: false,
                        supports_steer: false,
                        supports_interrupt: true,
                        supports_worktree_edits: false,
                        supports_native_compact: true,
                    },
                }
            }

            async fn run_turn(
                &self,
                _req: ChatProviderTurnRequest,
                _event_tx: mpsc::Sender<ChatTurnEvent>,
            ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
                unreachable!()
            }

            async fn steer_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _guidance: &str,
            ) -> Result<(), ChatProviderError> {
                Ok(())
            }

            async fn interrupt_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _reason: &str,
            ) -> Result<(), ChatProviderError> {
                Ok(())
            }

            async fn compact_session(
                &self,
                req: ChatSessionCompactRequest,
            ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
                if self.fail_first_only.swap(false, Ordering::SeqCst) {
                    let _drop_flag = DropFlag(Arc::clone(&self.dropped));
                    self.entered.notify_waiters();
                    std::future::pending::<()>().await;
                    unreachable!()
                }
                Ok(ChatSessionCompactOutput {
                    updated_handle: Some(req.existing_handle),
                    used_tokens: Some(4_200),
                    max_tokens: Some(200_000),
                })
            }
        }

        let tmp = tempfile::tempdir().expect("tempdir");
        let entered = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let provider: Arc<dyn HarnessProvider> = Arc::new(DisconnectTestCompactProvider {
            entered: Arc::clone(&entered),
            dropped: Arc::clone(&dropped),
            fail_first_only: Arc::new(AtomicBool::new(true)),
        });
        let provider_for_factory = Arc::clone(&provider);

        let executor = HostRuntimeExecutor::new(tmp.path().to_path_buf())
            .with_custom_harness_factory(Arc::new(move |_| {
                Some(Arc::clone(&provider_for_factory))
            }));

        let org_id = OrgId::new("org_exec_cmp_dc").unwrap();
        let session_id = ChatSessionId::new("cses_exec_cmp_dc").unwrap();
        let agent_id = AgentId::new("agent_exec_cmp_dc").unwrap();

        let (out_tx, _out_rx) = mpsc::channel(8);
        let exec_in_flight = executor.clone();
        let org_in_flight = org_id.clone();
        let sess_in_flight = session_id.clone();
        let agent_in_flight = agent_id.clone();
        let in_flight = tokio::spawn(async move {
            exec_in_flight
                .handle_rpc(
                    HostRpcRequest::SessionNativeCompact {
                        org_id: org_in_flight,
                        session_id: sess_in_flight,
                        agent_id: agent_in_flight,
                        runtime_kind: RuntimeKind::Codex,
                        mode: MODE_MANAGED_LOCAL.to_string(),
                        binary_path: None,
                        ws_url: None,
                        api_base_url: None,
                        api_secret: None,
                        existing_handle: serde_json::json!({ "thread_id": "thr_dc_1" }),
                        timeout_ms: 30_000,
                    },
                    out_tx,
                )
                .await
        });

        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("compact_session must enter before tunnel disconnect");
        assert_eq!(executor.active_compaction_count.load(Ordering::SeqCst), 1);

        // Drop the tunnel: MUST immediately cancel the in-flight compaction and release tracking.
        executor.handle_tunnel_disconnect().await;

        let res = tokio::time::timeout(Duration::from_secs(2), in_flight)
            .await
            .expect("in-flight compaction must terminate promptly on tunnel disconnect")
            .expect("task joined");
        match res {
            HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                retryable: true,
                message,
                ..
            } => {
                assert!(
                    message.to_ascii_lowercase().contains("tunnel"),
                    "unexpected disconnect message: {message}"
                );
            }
            other => {
                panic!("expected retryable Unavailable tunnel disconnect error, got {other:?}")
            }
        }
        assert!(
            dropped.load(Ordering::SeqCst),
            "in-flight compact_session future must be cancelled/dropped on tunnel disconnect"
        );
        assert_eq!(
            executor.active_compaction_count.load(Ordering::SeqCst),
            0,
            "active_compaction_count must return to 0 after tunnel disconnect"
        );

        // After tunnel reconnects, a subsequent compaction succeeds normally.
        let (out_tx2, _out_rx2) = mpsc::channel(8);
        let after_reconnect = executor
            .handle_rpc(
                HostRpcRequest::SessionNativeCompact {
                    org_id,
                    session_id,
                    agent_id,
                    runtime_kind: RuntimeKind::Codex,
                    mode: MODE_MANAGED_LOCAL.to_string(),
                    binary_path: None,
                    ws_url: None,
                    api_base_url: None,
                    api_secret: None,
                    existing_handle: serde_json::json!({ "thread_id": "thr_dc_2" }),
                    timeout_ms: 30_000,
                },
                out_tx2,
            )
            .await;
        match after_reconnect {
            HostRpcResult::Ok {
                payload:
                    HostRpcResponse::SessionNativeCompacted {
                        used_tokens: Some(4_200),
                        max_tokens: Some(200_000),
                        ..
                    },
            } => {}
            other => panic!("expected compaction after reconnect to succeed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn handle_rpc_session_native_compact_cancelled_by_closed_outbound_tx() {
        assert_admitted_compaction_cancelled(false).await;
    }

    #[tokio::test]
    async fn reader_exit_during_resolution_prevents_native_compaction() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, _rx) = mpsc::channel(8);
        let (closed, closed_rx) = watch::channel(false);
        let mock = Arc::new(MockHarnessProvider::new(
            RuntimeKind::Codex,
            dispatch_server::runtime::HarnessCapabilities {
                supports_native_compact: true,
                ..Default::default()
            },
        ));
        let provider = mock.clone();
        let executor = HostRuntimeExecutor::new(tmp.path().into()).with_custom_harness_factory(
            Arc::new(move |_| {
                closed.send_replace(true);
                Some(provider.clone())
            }),
        );
        let req = turn_request();
        let compact = HostRpcRequest::SessionNativeCompact {
            org_id: req.org_id,
            session_id: req.session_id,
            agent_id: req.agent_id,
            runtime_kind: req.runtime_kind,
            mode: req.mode,
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
            existing_handle: serde_json::json!({"thread_id": "thr_reader"}),
            timeout_ms: req.timeout_ms,
        };
        let result = executor
            .clone()
            .prepare_rpc(compact, tx.clone(), closed_rx)
            .await;
        assert!(matches!(
            result,
            HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                retryable: true,
                ..
            }
        ));
        assert!(!tx.is_closed());
        assert!(mock.compact_calls().is_empty());
        assert_eq!(executor.active_compaction_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn reader_exit_cancels_admitted_native_compaction_with_live_writer() {
        assert_admitted_compaction_cancelled(true).await;
    }

    async fn assert_admitted_compaction_cancelled(close_reader: bool) {
        use dispatch_server::runtime::{
            ChatProviderTurnOutput, ChatSessionCompactOutput, HarnessCapabilities,
            HarnessProviderDescriptor,
        };

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        #[derive(Debug)]
        struct OutboundClosedCompactProvider {
            calls: Arc<AtomicUsize>,
            entered: Arc<Notify>,
            dropped: Arc<AtomicBool>,
        }

        #[async_trait]
        impl HarnessProvider for OutboundClosedCompactProvider {
            fn runtime_kind(&self) -> RuntimeKind {
                RuntimeKind::Codex
            }

            fn descriptor(&self) -> HarnessProviderDescriptor {
                HarnessProviderDescriptor {
                    runtime_kind: RuntimeKind::Codex,
                    provider_id: "test-outbound-closed-compact".to_string(),
                    display_name: "Test Outbound Closed Compact".to_string(),
                    configured: true,
                    models: Vec::new(),
                    capabilities: HarnessCapabilities {
                        supports_streaming: true,
                        supports_session_resume: true,
                        supports_mcp: false,
                        supports_steer: false,
                        supports_interrupt: true,
                        supports_worktree_edits: false,
                        supports_native_compact: true,
                    },
                }
            }

            async fn run_turn(
                &self,
                _req: ChatProviderTurnRequest,
                _event_tx: mpsc::Sender<ChatTurnEvent>,
            ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
                unreachable!()
            }

            async fn steer_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _guidance: &str,
            ) -> Result<(), ChatProviderError> {
                Ok(())
            }

            async fn interrupt_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _reason: &str,
            ) -> Result<(), ChatProviderError> {
                Ok(())
            }

            async fn compact_session(
                &self,
                _req: ChatSessionCompactRequest,
            ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                let _drop_flag = DropFlag(Arc::clone(&self.dropped));
                self.entered.notify_waiters();
                std::future::pending::<()>().await;
                unreachable!()
            }
        }

        let tmp = tempfile::tempdir().expect("tempdir");
        let calls = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let provider: Arc<dyn HarnessProvider> = Arc::new(OutboundClosedCompactProvider {
            calls: Arc::clone(&calls),
            entered: Arc::clone(&entered),
            dropped: Arc::clone(&dropped),
        });
        let provider_for_factory = Arc::clone(&provider);

        let executor = HostRuntimeExecutor::new(tmp.path().to_path_buf())
            .with_custom_harness_factory(Arc::new(move |_| {
                Some(Arc::clone(&provider_for_factory))
            }));

        let org_id = OrgId::new("org_exec_cmp_tx").unwrap();
        let session_id = ChatSessionId::new("cses_exec_cmp_tx").unwrap();
        let agent_id = AgentId::new("agent_exec_cmp_tx").unwrap();

        // 1. Pre-closed `outbound_tx` MUST fail fast before invoking `provider.compact_session`.
        let (closed_tx, closed_rx) = mpsc::channel(8);
        drop(closed_rx);
        let fast_res = executor
            .handle_rpc(
                HostRpcRequest::SessionNativeCompact {
                    org_id: org_id.clone(),
                    session_id: session_id.clone(),
                    agent_id: agent_id.clone(),
                    runtime_kind: RuntimeKind::Codex,
                    mode: MODE_MANAGED_LOCAL.to_string(),
                    binary_path: None,
                    ws_url: None,
                    api_base_url: None,
                    api_secret: None,
                    existing_handle: serde_json::json!({ "thread_id": "thr_tx_pre" }),
                    timeout_ms: 30_000,
                },
                closed_tx,
            )
            .await;
        match fast_res {
            HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                retryable: true,
                message,
                ..
            } => {
                assert!(
                    message.to_ascii_lowercase().contains("tunnel"),
                    "unexpected pre-closed message: {message}"
                );
            }
            other => panic!("expected retryable Unavailable on closed outbound_tx, got {other:?}"),
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "pre-closed outbound_tx must fail fast without calling provider.compact_session"
        );
        assert_eq!(executor.active_compaction_count.load(Ordering::SeqCst), 0);

        // 2. Reader and writer exits must independently cancel an admitted compaction.
        let (out_tx, out_rx) = mpsc::channel(8);
        let (closed, closed_rx) = watch::channel(false);
        let writer = out_tx.clone();
        let exec_in_flight = executor.clone();
        let in_flight = tokio::spawn(async move {
            exec_in_flight
                .prepare_rpc(
                    HostRpcRequest::SessionNativeCompact {
                        org_id,
                        session_id,
                        agent_id,
                        runtime_kind: RuntimeKind::Codex,
                        mode: MODE_MANAGED_LOCAL.to_string(),
                        binary_path: None,
                        ws_url: None,
                        api_base_url: None,
                        api_secret: None,
                        existing_handle: serde_json::json!({ "thread_id": "thr_tx_mid" }),
                        timeout_ms: 30_000,
                    },
                    out_tx,
                    closed_rx,
                )
                .await
        });

        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("compact_session must enter before disconnect");
        assert_eq!(executor.active_compaction_count.load(Ordering::SeqCst), 1);

        if close_reader {
            closed.send_replace(true);
        } else {
            drop(out_rx);
        }

        let mid_res = tokio::time::timeout(Duration::from_secs(2), in_flight)
            .await
            .expect("in-flight compaction must cancel promptly on disconnect")
            .expect("task joined");
        if close_reader {
            assert!(!writer.is_closed());
            assert_eq!(executor.disconnect_epoch.load(Ordering::SeqCst), 0);
        }
        match mid_res {
            HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                retryable: true,
                message,
                ..
            } => {
                assert!(
                    message.to_ascii_lowercase().contains("tunnel"),
                    "unexpected mid-flight closed message: {message}"
                );
            }
            other => {
                panic!("expected retryable Unavailable on disconnect, got {other:?}")
            }
        }
        assert!(
            dropped.load(Ordering::SeqCst),
            "in-flight compact_session future must be dropped on disconnect"
        );
        assert_eq!(executor.active_compaction_count.load(Ordering::SeqCst), 0);
    }
}
