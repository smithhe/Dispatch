//! Server-owned, event-sourced live chat turn runtime, scoped MCP bridge provisioning,
//! approval card routing, opt-in Git checkpoint orchestration, and live event pub/sub.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::Duration;

use chrono::Utc;
use dispatch_core::{
    ActionType, AgentId, AgentStatus, ChatAutonomyMode, ChatMessageId, ChatMessageRole,
    ChatMessageStatus, ChatSessionId, ChatTurnId, ChatTurnMode, ChatTurnStatus, CredentialId,
    DecisionCard, DecisionCardId, DecisionCardKind, DecisionResolution, EnvironmentTier, OrgId,
    RepoIdentifier, RuntimeKind, compute_effective_chat_autonomy, validate_chat_message_content,
};
use rand::TryRngCore as _;
use rand::rngs::OsRng;
use serde_json::{Value, json};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, broadcast, mpsc, oneshot};

use crate::auth::{AuthService, OwnerPrincipal};
use crate::hosts::{HostService, HostSlotAcquireOutcome, HostSlotPermit, effective_agent_host_id};
use crate::runtime::{
    CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision, ChatApprovalRequest,
    ChatProviderError, ChatProviderTurnRequest, ChatSessionCompactOutput,
    ChatSessionCompactRequest, ChatTurnEvent, HarnessProvider, HarnessProviderDescriptor,
    HarnessProviderRegistry, McpBridgeConfig, PendingChatApproval, RuntimeSecret,
};
use crate::storage::Redactor;

use super::OwnerError;
use super::ai::{WorkspaceAiHarnessError, WorkspaceAiService};
use super::backend::{
    AgentChatEventRecord, AgentChatMessageRecord, AgentChatRuntimeHandleRecord,
    AgentChatSessionRecord, AgentChatTurnRecord, AppendChatEventInput, AppendChatMessageInput,
    ChatHandleUpdate, ChatLeaseRenewal, ChatTurnEffects, ClaimNextChatTurnResult,
    CompleteChatTurnInput, DECISION_CARD_ALREADY_RESOLVED_ERR, DecisionCardRecord,
    EnqueueChatTurnInput, OwnerBackend, ResolveDecisionCardInput, maintain_turn_lease,
};
use super::service::OwnerService;
use super::types::{
    AgentChatEventItem, AgentChatMessageItem, AgentChatSessionSummary, AgentChatTurnItem,
    ChatContextUsage, ChatEventsListResponse, ChatProvidersResponse, ChatTurnDiffResponse,
    ChatTurnListResponse, CompactChatSessionResponse, CreateChatTurnRequest,
    CreateChatTurnResponse, InboxResolutionAction, InterruptChatTurnRequest,
    InterruptChatTurnResponse, MarkChatSessionReadRequest, MarkChatSessionReadResponse,
    OrgChatStreamEvent, ResolveChatApprovalRequest, ResolveChatApprovalResponse,
    ResolveInboxCardRequest, RollbackChatCheckpointResponse, SteerChatTurnRequest,
    SteerChatTurnResponse,
};
use super::worktree::{
    ChatWorktreeConfig, ChatWorktreeManager, GitChatWorktreeManager, NoopChatWorktreeManager,
    WorktreeError,
};

const SESSION_BUS_CAPACITY: usize = 256;
const ORG_BUS_CAPACITY: usize = 512;
const DEFAULT_MAX_CONCURRENT_STREAMS: usize = 256;
const DEFAULT_TURN_TIMEOUT: Duration = Duration::from_secs(120);
const EPHEMERAL_CHAT_MCP_TOKEN_TTL_SECS: i64 = 900;
const CHAT_APPROVAL_TOKEN_RENEW_INTERVAL: Duration = Duration::from_secs(60);
const MAX_CHAT_HISTORY_TURNS: usize = 20;
const MAX_CHAT_HISTORY_TURN_BYTES: usize = 4096;
const MAX_CHAT_MODEL_NAME_BYTES: usize = 128;

const CHAT_LEASE_LOST: &str = "Interrupted after losing the chat turn lease";
const CHAT_SERVER_SHUTDOWN: &str = "Interrupted by server shutdown";

enum ChatInterrupt {
    Owner(String),
    LeaseLost,
}

impl ChatInterrupt {
    fn reason(&self) -> &str {
        match self {
            Self::Owner(reason) => reason,
            Self::LeaseLost => CHAT_LEASE_LOST,
        }
    }
}

#[derive(Clone)]
struct ActiveTurnControl {
    turn_id: ChatTurnId,
    runtime_kind: Option<RuntimeKind>,
    provider: Option<Arc<dyn HarnessProvider>>,
    interrupt_requested: Arc<AtomicBool>,
    interrupt_reason: Arc<StdMutex<Option<ChatInterrupt>>>,
    /// Set once the provider accepts an interrupt, so heartbeats stop repeating it.
    interrupt_acknowledged: Arc<AtomicBool>,
}

impl ActiveTurnControl {
    /// Keeps the first reason. Returns whether this request recorded it.
    fn request_interrupt(&self, reason: &str) -> bool {
        let mut current = self
            .interrupt_reason
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if current.is_some() {
            return false;
        }
        *current = Some(ChatInterrupt::Owner(reason.to_string()));
        self.interrupt_requested.store(true, Ordering::SeqCst);
        true
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionSlotKind {
    Draining,
    ExclusiveNonDraining,
}

type SessionBusMap = HashMap<(OrgId, ChatSessionId), broadcast::Sender<AgentChatEventItem>>;
type SessionSlotMap = Arc<StdMutex<HashMap<(OrgId, ChatSessionId), SessionSlotKind>>>;

/// Pruned subscription wrapper around a per-session broadcast receiver.
///
/// When the last live subscriber for `(org_id, session_id)` drops, the corresponding
/// `session_buses` entry is automatically removed to prevent unbounded memory growth.
pub struct SessionBusSubscription {
    buses: Weak<StdMutex<SessionBusMap>>,
    key: (OrgId, ChatSessionId),
    rx: Option<broadcast::Receiver<AgentChatEventItem>>,
}

impl SessionBusSubscription {
    /// Receives the next live event on this session stream.
    pub async fn recv(&mut self) -> Result<AgentChatEventItem, broadcast::error::RecvError> {
        match self.rx.as_mut() {
            Some(rx) => rx.recv().await,
            None => Err(broadcast::error::RecvError::Closed),
        }
    }
}

impl Drop for SessionBusSubscription {
    fn drop(&mut self) {
        // Drop the broadcast receiver FIRST so `receiver_count()` reflects our departure.
        let _ = self.rx.take();
        let Some(buses) = self.buses.upgrade() else {
            return;
        };
        let mut map = buses.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(tx) = map.get(&self.key)
            && tx.receiver_count() == 0
        {
            map.remove(&self.key);
        }
    }
}

/// RAII slot guard holding exclusive per-session turn/worker ownership in `ChatRuntimeEngine`.
pub struct SessionWorkerGuard {
    session_slots: SessionSlotMap,
    slot_released: Arc<Notify>,
    key: (OrgId, ChatSessionId),
    released: bool,
}

impl SessionWorkerGuard {
    fn release(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let mut slots = self.session_slots.lock().unwrap_or_else(|e| e.into_inner());
        slots.remove(&self.key);
        drop(slots);
        self.slot_released.notify_waiters();
    }
}

impl Drop for SessionWorkerGuard {
    fn drop(&mut self) {
        self.release();
    }
}

#[derive(Default)]
struct ActiveTurnState {
    turns: HashMap<(OrgId, ChatSessionId), ActiveTurnControl>,
    pending_interrupts: HashMap<(OrgId, ChatSessionId, ChatTurnId), String>,
    claiming_sessions: HashSet<(OrgId, ChatSessionId)>,
}

struct ActiveTurnGuard {
    active_turns: Arc<StdMutex<ActiveTurnState>>,
    key: (OrgId, ChatSessionId),
}

impl Drop for ActiveTurnGuard {
    fn drop(&mut self) {
        let mut guard = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
        guard.turns.remove(&self.key);
    }
}

struct ClaimingSessionGuard {
    active_turns: Arc<StdMutex<ActiveTurnState>>,
    key: (OrgId, ChatSessionId),
    disarmed: bool,
}

impl Drop for ClaimingSessionGuard {
    fn drop(&mut self) {
        if !self.disarmed {
            let mut guard = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            guard.claiming_sessions.remove(&self.key);
            guard
                .pending_interrupts
                .retain(|(o, s, _), _| o != &self.key.0 || s != &self.key.1);
        }
    }
}

struct McpTokenRevokeGuard {
    auth: AuthService,
    token_id: Option<CredentialId>,
}

impl McpTokenRevokeGuard {
    fn new(auth: AuthService, token_id: CredentialId) -> Self {
        Self {
            auth,
            token_id: Some(token_id),
        }
    }

    async fn revoke_now(&mut self) {
        if let Some(token_id) = self.token_id.take() {
            let _ = self.auth.revoke_worker_token(&token_id).await;
        }
    }
}

impl Drop for McpTokenRevokeGuard {
    fn drop(&mut self) {
        if let Some(token_id) = self.token_id.take() {
            let auth = self.auth.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = auth.revoke_worker_token(&token_id).await;
                });
            }
        }
    }
}

type PendingApprovalsMap =
    Arc<StdMutex<HashMap<(OrgId, DecisionCardId), oneshot::Sender<ChatApprovalDecision>>>>;

const MAX_TRACKED_SESSION_APPROVALS: usize = 256;

enum SessionApprovalState {
    Pending {
        tx: oneshot::Sender<ChatApprovalDecision>,
    },
    Resolving {
        done: Arc<Notify>,
    },
    Resolved,
    Cancelled,
}

struct PendingSessionApprovalEntry {
    turn_id: ChatTurnId,
    created_at: std::time::Instant,
    waiter_claimed_by_owner: bool,
    dropped: bool,
    state: SessionApprovalState,
}

type PendingSessionApprovalsMap =
    Arc<StdMutex<HashMap<(OrgId, ChatSessionId, DecisionCardId), PendingSessionApprovalEntry>>>;

#[cfg(test)]
type TestResolvePauseGate = Arc<StdMutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>>;

struct ResolvingApprovalGuard {
    map: PendingSessionApprovalsMap,
    key: (OrgId, ChatSessionId, DecisionCardId),
    tx: Option<oneshot::Sender<ChatApprovalDecision>>,
    done: Arc<Notify>,
}

impl ResolvingApprovalGuard {
    fn commit(mut self) -> (oneshot::Sender<ChatApprovalDecision>, Arc<Notify>) {
        let tx = self
            .tx
            .take()
            .expect("ResolvingApprovalGuard committed at most once");
        {
            let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = map.get_mut(&self.key) {
                entry.state = SessionApprovalState::Resolved;
                entry.waiter_claimed_by_owner = true;
            }
        }
        (tx, Arc::clone(&self.done))
    }
}

impl Drop for ResolvingApprovalGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            {
                let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(entry) = map.get_mut(&self.key)
                    && matches!(
                        &entry.state,
                        SessionApprovalState::Resolving { done }
                            if Arc::ptr_eq(done, &self.done)
                    )
                {
                    if entry.dropped {
                        entry.state = SessionApprovalState::Cancelled;
                    } else {
                        entry.state = SessionApprovalState::Pending { tx };
                    }
                }
            }
            self.done.notify_waiters();
        }
    }
}

fn prune_terminal_session_approvals(
    map: &mut HashMap<(OrgId, ChatSessionId, DecisionCardId), PendingSessionApprovalEntry>,
) {
    if map.len() <= MAX_TRACKED_SESSION_APPROVALS {
        return;
    }
    let excess = map.len() - MAX_TRACKED_SESSION_APPROVALS;
    let mut terminal_keys: Vec<((OrgId, ChatSessionId, DecisionCardId), std::time::Instant)> = map
        .iter()
        .filter(|(_, entry)| {
            entry.dropped
                && matches!(
                    entry.state,
                    SessionApprovalState::Resolved | SessionApprovalState::Cancelled
                )
        })
        .map(|(k, entry)| (k.clone(), entry.created_at))
        .collect();
    terminal_keys.sort_by_key(|(_, ts)| *ts);
    for (k, _) in terminal_keys.into_iter().take(excess) {
        map.remove(&k);
    }
}

#[derive(Clone)]
struct WaitingSessionEntry {
    agent_id: AgentId,
    notify: Arc<Notify>,
}

type SessionWaitNotifiersMap = Arc<StdMutex<HashMap<(OrgId, ChatSessionId), WaitingSessionEntry>>>;

struct SessionWaitNotifierGuard {
    notifiers: SessionWaitNotifiersMap,
    key: (OrgId, ChatSessionId),
}

impl Drop for SessionWaitNotifierGuard {
    fn drop(&mut self) {
        let mut map = self.notifiers.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(&self.key);
    }
}

fn host_slot_db_backoff_delay(retry_count: u32) -> Duration {
    const HOST_SLOT_DB_RETRY_BASE_MS: u64 = 100;
    const HOST_SLOT_DB_RETRY_MAX_MS: u64 = 5_000;
    let shift = retry_count.min(6);
    let delay_ms = HOST_SLOT_DB_RETRY_BASE_MS
        .saturating_mul(1u64 << shift)
        .min(HOST_SLOT_DB_RETRY_MAX_MS);
    Duration::from_millis(delay_ms)
}

/// Server-owned async coordinator driving durable queued chat turns, live streaming events,
/// scoped MCP bridge credentials, Decision Inbox approval cards, and opt-in Git checkpoints.
#[derive(Clone)]
pub struct ChatRuntimeEngine {
    providers: HarnessProviderRegistry,
    hosts: Option<HostService>,
    worktrees: Arc<dyn ChatWorktreeManager>,
    session_buses: Arc<StdMutex<SessionBusMap>>,
    org_bus: broadcast::Sender<OrgChatStreamEvent>,
    stream_permits: Arc<Semaphore>,
    session_slots: SessionSlotMap,
    slot_released: Arc<Notify>,
    session_wait_notifiers: SessionWaitNotifiersMap,
    shutting_down: Arc<AtomicBool>,
    shutdown_notify: Arc<Notify>,
    claims: tokio::sync::watch::Sender<()>,
    lease_duration: Duration,
    heartbeat_interval: Duration,
    #[cfg(test)]
    test_fail_post_acquire_get_agent_remaining: Arc<StdMutex<usize>>,
    #[cfg(test)]
    test_fail_session_approval_resolve_append_remaining: Arc<StdMutex<usize>>,
    #[cfg(test)]
    test_fail_session_approval_request_append_remaining: Arc<StdMutex<usize>>,
    #[cfg(test)]
    test_pause_session_approval_resolve_append: TestResolvePauseGate,
    active_turns: Arc<StdMutex<ActiveTurnState>>,
    pending_approvals: PendingApprovalsMap,
    pending_session_approvals: PendingSessionApprovalsMap,
    turn_timeout: Duration,
    approval_timeout: Option<Duration>,
}

impl fmt::Debug for ChatRuntimeEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChatRuntimeEngine")
            .field("providers", &self.providers.list_descriptors())
            .field("worktrees_configured", &self.worktrees.is_configured())
            .field("turn_timeout", &self.turn_timeout)
            .field("approval_timeout", &self.approval_timeout)
            .finish()
    }
}

impl ChatRuntimeEngine {
    /// Initializes a [`ChatRuntimeEngine`] from environment variables.
    pub fn from_env() -> Self {
        let env: HashMap<String, String> = std::env::vars().collect();
        Self::from_env_map(&env)
    }

    /// Initializes a [`ChatRuntimeEngine`] from an explicit environment key/value map.
    pub fn from_env_map(env: &HashMap<String, String>) -> Self {
        let providers = HarnessProviderRegistry::from_env_map(env);
        let wt_cfg = ChatWorktreeConfig::from_env_map(env);
        let worktrees: Arc<dyn ChatWorktreeManager> = if wt_cfg.root_dir.is_some() {
            Arc::new(GitChatWorktreeManager::new(wt_cfg))
        } else {
            Arc::new(NoopChatWorktreeManager)
        };
        Self::new(providers, worktrees)
    }

    /// Constructs a [`ChatRuntimeEngine`] with explicit provider registry and worktree manager.
    pub fn new(
        providers: HarnessProviderRegistry,
        worktrees: Arc<dyn ChatWorktreeManager>,
    ) -> Self {
        let (org_bus, _) = broadcast::channel(ORG_BUS_CAPACITY);
        Self {
            providers,
            hosts: None,
            worktrees,
            session_buses: Arc::new(StdMutex::new(HashMap::new())),
            org_bus,
            stream_permits: Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT_STREAMS)),
            session_slots: Arc::new(StdMutex::new(HashMap::new())),
            slot_released: Arc::new(Notify::new()),
            session_wait_notifiers: Arc::new(StdMutex::new(HashMap::new())),
            shutting_down: Arc::new(AtomicBool::new(false)),
            shutdown_notify: Arc::new(Notify::new()),
            claims: tokio::sync::watch::Sender::new(()),
            lease_duration: super::backend::CHAT_LEASE
                .to_std()
                .expect("positive chat lease"),
            heartbeat_interval: Duration::from_secs(5),
            #[cfg(test)]
            test_fail_post_acquire_get_agent_remaining: Arc::new(StdMutex::new(0)),
            #[cfg(test)]
            test_fail_session_approval_resolve_append_remaining: Arc::new(StdMutex::new(0)),
            #[cfg(test)]
            test_fail_session_approval_request_append_remaining: Arc::new(StdMutex::new(0)),
            #[cfg(test)]
            test_pause_session_approval_resolve_append: Arc::new(StdMutex::new(None)),
            active_turns: Arc::new(StdMutex::new(ActiveTurnState::default())),
            pending_approvals: Arc::new(StdMutex::new(HashMap::new())),
            pending_session_approvals: Arc::new(StdMutex::new(HashMap::new())),
            turn_timeout: DEFAULT_TURN_TIMEOUT,
            approval_timeout: None,
        }
    }

    /// Attaches a [`HostService`] so turns route through each agent's assigned host and
    /// isolated per-agent harness auth directory (local or linked remote host).
    pub fn with_host_service(mut self, hosts: HostService) -> Self {
        self.hosts = Some(hosts);
        self
    }

    /// Replaces the entire [`HarnessProviderRegistry`].
    pub fn with_provider_registry(mut self, registry: HarnessProviderRegistry) -> Self {
        self.providers = registry;
        self
    }

    /// Registers or replaces a single [`HarnessProvider`] in the registry (cloning the inner
    /// registry map so builder-style test overrides remain isolated).
    pub fn with_provider(mut self, provider: Arc<dyn HarnessProvider>) -> Self {
        let mut next = self.providers.deep_clone();
        next.register(provider);
        self.providers = next;
        self
    }

    /// Returns a handle to the shared live [`HarnessProviderRegistry`] for hot-reloading.
    pub fn provider_registry(&self) -> HarnessProviderRegistry {
        self.providers.clone()
    }

    /// Hot-reloads an organization-scoped [`HarnessProvider`] in place without restarting the
    /// server.
    pub fn set_org_provider(
        &self,
        org_id: &OrgId,
        provider: Arc<dyn HarnessProvider>,
    ) -> Option<Arc<dyn HarnessProvider>> {
        self.providers.set_org_provider(org_id, provider)
    }

    /// Clears an organization-scoped [`HarnessProvider`] override, reverting to base/env defaults.
    pub fn clear_org_provider(
        &self,
        org_id: &OrgId,
        kind: RuntimeKind,
    ) -> Option<Arc<dyn HarnessProvider>> {
        self.providers.clear_org_provider(org_id, kind)
    }

    /// Replaces the [`ChatWorktreeManager`].
    pub fn with_worktree_manager(mut self, worktrees: Arc<dyn ChatWorktreeManager>) -> Self {
        self.worktrees = worktrees;
        self
    }

    /// Limit how long a running provider waits to notice a Stop on another replica.
    pub fn with_heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = interval.max(Duration::from_millis(10));
        self
    }

    /// Overrides the per-turn execution timeout.
    pub fn with_turn_timeout(mut self, timeout: Duration) -> Self {
        self.turn_timeout = timeout.max(Duration::from_millis(50));
        self
    }

    /// Overrides the bounded wait timeout for live mid-turn approval pauses.
    pub fn with_approval_timeout(mut self, timeout: Duration) -> Self {
        self.approval_timeout = Some(timeout.max(Duration::from_millis(25)));
        self
    }

    fn register_session_wait(
        &self,
        key: &(OrgId, ChatSessionId),
        agent_id: &AgentId,
    ) -> (SessionWaitNotifierGuard, Arc<Notify>) {
        let notify = Arc::new(Notify::new());
        self.session_wait_notifiers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                key.clone(),
                WaitingSessionEntry {
                    agent_id: agent_id.clone(),
                    notify: notify.clone(),
                },
            );
        let guard = SessionWaitNotifierGuard {
            notifiers: self.session_wait_notifiers.clone(),
            key: key.clone(),
        };
        (guard, notify)
    }

    /// Wakes a session worker waiting on a per-host concurrency slot (for example after cancelling
    /// a queued turn or archiving the session).
    pub fn notify_waiting_session(&self, org_id: &OrgId, session_id: &ChatSessionId) {
        let notify = {
            let map = self
                .session_wait_notifiers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.get(&(org_id.clone(), session_id.clone()))
                .map(|entry| Arc::clone(&entry.notify))
        };
        if let Some(notify) = notify {
            notify.notify_one();
        }
    }

    /// Wakes all session workers belonging to `agent_id` that are waiting on a per-host
    /// concurrency slot (for example when the agent changes host or availability).
    pub fn notify_waiting_sessions_for_agent(&self, org_id: &OrgId, agent_id: &AgentId) {
        let notifies: Vec<Arc<Notify>> = {
            let map = self
                .session_wait_notifiers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.iter()
                .filter(|((o, _), entry)| o == org_id && &entry.agent_id == agent_id)
                .map(|(_, entry)| Arc::clone(&entry.notify))
                .collect()
        };
        for notify in notifies {
            notify.notify_one();
        }
    }

    /// Marks the runtime engine as shutting down and wakes all sessions waiting for host slots.
    pub fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        self.shutdown_notify.notify_waiters();
        let notifies: Vec<Arc<Notify>> = {
            let map = self
                .session_wait_notifiers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.values()
                .map(|entry| Arc::clone(&entry.notify))
                .collect()
        };
        for notify in notifies {
            notify.notify_one();
        }
    }

    pub(crate) async fn drain_claims(&self) {
        self.claims.closed().await;
    }

    async fn wait_host_slot_db_backoff(&self, retry_count: &mut u32) -> bool {
        self.wait_host_slot_db_backoff_with_cancel(retry_count, None, None)
            .await
    }

    async fn wait_host_slot_db_backoff_with_cancel(
        &self,
        retry_count: &mut u32,
        interrupt_flag: Option<&AtomicBool>,
        cancel_notify: Option<&Notify>,
    ) -> bool {
        let delay = host_slot_db_backoff_delay(*retry_count);
        *retry_count = retry_count.saturating_add(1);

        let shutdown_notified = self.shutdown_notify.notified();
        tokio::pin!(shutdown_notified);
        shutdown_notified.as_mut().enable();
        if self.shutting_down.load(Ordering::SeqCst)
            || interrupt_flag.is_some_and(|f| f.load(Ordering::SeqCst))
        {
            return false;
        }
        if let Some(cancel) = cancel_notify {
            let cancel_notified = cancel.notified();
            tokio::pin!(cancel_notified);
            cancel_notified.as_mut().enable();
            if interrupt_flag.is_some_and(|f| f.load(Ordering::SeqCst)) {
                return false;
            }
            tokio::select! {
                biased;
                _ = shutdown_notified => false,
                _ = cancel_notified => !self.shutting_down.load(Ordering::SeqCst)
                    && !interrupt_flag.is_some_and(|f| f.load(Ordering::SeqCst)),
                _ = tokio::time::sleep(delay) => !self.shutting_down.load(Ordering::SeqCst)
                    && !interrupt_flag.is_some_and(|f| f.load(Ordering::SeqCst)),
            }
        } else {
            tokio::select! {
                biased;
                _ = shutdown_notified => false,
                _ = tokio::time::sleep(delay) => !self.shutting_down.load(Ordering::SeqCst)
                    && !interrupt_flag.is_some_and(|f| f.load(Ordering::SeqCst)),
            }
        }
    }

    /// Returns the number of currently active live mid-turn approval waiters (both DB-backed
    /// Decision Inbox cards and live session-scoped workspace approvals).
    pub fn pending_approval_count(&self) -> usize {
        let db_waiters = self
            .pending_approvals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len();
        let session_waiters = self
            .pending_session_approvals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter(|e| {
                matches!(
                    e.state,
                    SessionApprovalState::Pending { .. } | SessionApprovalState::Resolving { .. }
                )
            })
            .count();
        db_waiters + session_waiters
    }

    /// Returns the number of live pending session-scoped approval waiters for `(org_id, session_id)`.
    pub fn pending_session_approval_count(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> u32 {
        let count = self
            .pending_session_approvals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|((o, s, _), entry)| {
                o == org_id
                    && s == session_id
                    && matches!(
                        entry.state,
                        SessionApprovalState::Pending { .. }
                            | SessionApprovalState::Resolving { .. }
                    )
            })
            .count();
        u32::try_from(count).unwrap_or(u32::MAX)
    }

    /// Enriches a chat session summary with live session-scoped pending approval counts.
    pub fn enrich_session_summary(&self, summary: &mut AgentChatSessionSummary) {
        let live_pending = self.pending_session_approval_count(&summary.org_id, &summary.id);
        if live_pending > 0 {
            summary.pending_approval_count =
                summary.pending_approval_count.saturating_add(live_pending);
            summary.needs_attention = true;
        }
    }

    /// Returns descriptors for all registered chat harness providers.
    pub fn list_providers(&self) -> ChatProvidersResponse {
        ChatProvidersResponse {
            providers: self.providers.list_descriptors(),
        }
    }

    /// Returns descriptors for all effective chat harness providers for `org_id`.
    pub fn list_providers_for_org(&self, org_id: &OrgId) -> ChatProvidersResponse {
        ChatProvidersResponse {
            providers: self.providers.list_descriptors_for_org(org_id),
        }
    }

    /// Returns the registered provider descriptor list.
    pub fn provider_descriptors(&self) -> Vec<HarnessProviderDescriptor> {
        self.providers.list_descriptors()
    }

    /// Looks up a configured live provider for `runtime_kind`, returning `None` when unconfigured.
    pub fn configured_provider(
        &self,
        runtime_kind: RuntimeKind,
    ) -> Option<Arc<dyn HarnessProvider>> {
        self.providers
            .get(runtime_kind)
            .filter(|p| p.descriptor().configured)
    }

    /// Looks up the configured live provider for `(org_id, runtime_kind)`, checking org-scoped
    /// hot-reloaded overrides before base/env providers.
    pub fn configured_provider_for_org(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Option<Arc<dyn HarnessProvider>> {
        self.providers
            .get_for_org(org_id, runtime_kind)
            .filter(|p| p.descriptor().configured)
    }

    /// Subscribes to live ordered events for `(org_id, session_id)` with automatic pruning on drop.
    pub fn subscribe_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> SessionBusSubscription {
        let key = (org_id.clone(), session_id.clone());
        let rx = {
            let mut map = self.session_buses.lock().unwrap_or_else(|e| e.into_inner());
            let sender = map
                .entry(key.clone())
                .or_insert_with(|| broadcast::channel(SESSION_BUS_CAPACITY).0);
            sender.subscribe()
        };
        SessionBusSubscription {
            buses: Arc::downgrade(&self.session_buses),
            key,
            rx: Some(rx),
        }
    }

    /// Subscribes to org-level thread status, attention, and unread updates.
    pub fn subscribe_org(&self) -> broadcast::Receiver<OrgChatStreamEvent> {
        self.org_bus.subscribe()
    }

    /// Acquires a bounded concurrent stream/WebSocket permit, returning `503 Service Unavailable`
    /// when the server's live stream cap is saturated.
    pub fn try_acquire_stream_permit(&self) -> Result<OwnedSemaphorePermit, OwnerError> {
        Arc::clone(&self.stream_permits)
            .try_acquire_owned()
            .map_err(|_| OwnerError::ServiceUnavailable("live chat stream capacity exceeded"))
    }

    /// Acquires an exclusive per-session slot for legacy synchronous `POST /messages` calls so
    /// they never race with queued/running turns in [`ChatRuntimeEngine`].
    pub fn try_acquire_legacy_session_slot(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Option<SessionWorkerGuard> {
        let key = (org_id.clone(), session_id.clone());
        let mut slots = self.session_slots.lock().unwrap_or_else(|e| e.into_inner());
        if slots.contains_key(&key) {
            return None;
        }
        slots.insert(key.clone(), SessionSlotKind::ExclusiveNonDraining);
        Some(SessionWorkerGuard {
            session_slots: Arc::clone(&self.session_slots),
            slot_released: Arc::clone(&self.slot_released),
            key,
            released: false,
        })
    }

    /// Publishes an org-level chat stream lifecycle update (e.g. session created, updated, or
    /// legacy message posted).
    pub fn publish_session_lifecycle_event(&self, session: &AgentChatSessionRecord, kind: &str) {
        self.publish_org_event(org_event_from_session(session, kind, None, None));
    }

    /// Publishes an event onto a `/chat` session's live stream and org stream.
    pub fn publish_session_and_org_event(
        &self,
        session: &AgentChatSessionRecord,
        event: &AgentChatEventItem,
        kind: &str,
    ) {
        self.publish_session_event(event);
        self.publish_org_event(org_event_from_session(session, kind, None, None));
    }

    /// Publishes a `comms_room_opened` telemetry event onto a parent `/chat` session's live
    /// session stream and org stream so `/chat` renders a jump link chip immediately.
    pub fn publish_comms_room_opened(
        &self,
        session: &AgentChatSessionRecord,
        event: &AgentChatEventItem,
    ) {
        self.publish_session_and_org_event(session, event, "comms_room_opened");
    }

    /// Enqueues a follow-up bridge turn on an active `/chat` session (used when answering inline
    /// questions or reporting back after a child comms room closes) and starts the session worker.
    ///
    /// Returns `Ok(None)` without failing if the session or its agent is missing/inactive/archived.
    pub async fn enqueue_bridge_followup_turn(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        content: String,
    ) -> Result<Option<AgentChatTurnItem>, OwnerError> {
        let Some((resolved_org_id, org_name)) = owner.resolve_org(Some(org_id.as_str())).await?
        else {
            return Ok(None);
        };
        let backend = owner.backend();
        let Some(session) = backend
            .get_chat_session(&resolved_org_id, session_id)
            .await?
        else {
            return Ok(None);
        };
        if session.status != dispatch_core::ChatSessionStatus::Active {
            return Ok(None);
        }
        let Some(agent) = backend
            .get_agent(&resolved_org_id, &session.agent_id)
            .await?
        else {
            return Ok(None);
        };
        if agent.status() != AgentStatus::Active {
            return Ok(None);
        }

        let (redacted, _) = ai_service.redact_text(&content);
        let safe_content = truncate_utf8_bytes(
            redacted.replace('\0', "").trim(),
            dispatch_core::MAX_CHAT_MESSAGE_CONTENT_LEN,
        );
        if safe_content.is_empty() {
            return Ok(None);
        }

        let turn_id =
            ChatTurnId::new(generate_random_hex_id("turn_")?).map_err(|_| OwnerError::Internal)?;
        let owner_msg_id = ChatMessageId::new(generate_random_hex_id("cmsg_")?)
            .map_err(|_| OwnerError::Internal)?;

        let (session_rec, _owner_msg, turn_rec) = backend
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id,
                owner_message_id: owner_msg_id,
                org_id: resolved_org_id.clone(),
                session_id: session_id.clone(),
                mode: ChatTurnMode::Send,
                initial_status: ChatTurnStatus::Queued,
                content: safe_content,
            })
            .await?;

        self.publish_org_event(org_event_from_session(
            &session_rec,
            "turn_queued",
            Some(turn_rec.id.clone()),
            Some(turn_rec.status),
        ));

        self.ensure_session_worker_running(
            owner.clone(),
            auth.clone(),
            ai_service.clone(),
            resolved_org_id,
            org_name,
            session_id.clone(),
        );

        Ok(Some(format_chat_turn(turn_rec)))
    }

    /// Recovers stale `running` turns left behind by a prior server crash/restart (finalizing them
    /// as `interrupted` with a durable terminal event) and restarts serial drain workers for any
    /// sessions that still have `queued` turns.
    pub async fn recover_stale_turns(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
    ) -> Result<usize, OwnerError> {
        let backend = owner.backend();
        let active_turns = backend.list_active_chat_turns().await?;
        let mut recovered_count = 0usize;
        let mut queued_sessions: Vec<(OrgId, ChatSessionId)> = Vec::new();
        let mut seen_sessions: HashSet<(OrgId, ChatSessionId)> = HashSet::new();

        for turn in active_turns {
            let key = (turn.org_id.clone(), turn.session_id.clone());
            match turn.status {
                ChatTurnStatus::Running => {
                    let is_locally_owned = {
                        let st = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
                        st.turns.get(&key).is_some_and(|a| a.turn_id == turn.id)
                            || st.claiming_sessions.contains(&key)
                    };
                    if is_locally_owned {
                        continue;
                    }
                    match self
                        .finalize_orphan(
                            owner,
                            &turn.org_id,
                            &turn.session_id,
                            &turn.id,
                            "Interrupted by server restart",
                        )
                        .await
                    {
                        Ok(_) => {
                            recovered_count += 1;
                            continue;
                        }
                        Err(OwnerError::Conflict(_)) => {}
                        Err(err) => {
                            tracing::warn!(session_id = %turn.session_id, error = ?err, "deferring chat recovery to session worker");
                        }
                    }
                    // Recheck at expiry even if the peer crashed with no queued siblings.
                    if seen_sessions.insert(key.clone()) {
                        queued_sessions.push(key);
                    }
                }
                ChatTurnStatus::Queued if seen_sessions.insert(key.clone()) => {
                    queued_sessions.push(key);
                    recovered_count += 1;
                }
                _ => {}
            }
        }

        for (org_id, session_id) in queued_sessions {
            let org_name = match backend.get_organization(&org_id).await {
                Ok(Some(org)) => org.name().to_string(),
                Ok(None) => org_id.to_string(),
                Err(err) => {
                    tracing::warn!(%org_id, %session_id, error = ?err, "failed to load organization name during chat recovery");
                    org_id.to_string()
                }
            };
            self.ensure_session_worker_running(
                owner.clone(),
                auth.clone(),
                ai_service.clone(),
                org_id,
                org_name,
                session_id,
            );
        }

        Ok(recovered_count)
    }

    fn active_turn(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
    ) -> Option<ActiveTurnControl> {
        self.active_turns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .turns
            .get(&(org_id.clone(), session_id.clone()))
            .filter(|active| &active.turn_id == turn_id)
            .cloned()
    }

    /// Deliver an interrupt and record its acceptance. A provider that is still starting
    /// the turn rejects it, so an error means the request must be delivered again.
    async fn interrupt_provider(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        active: &ActiveTurnControl,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        let provider = active
            .runtime_kind
            .and_then(|runtime_kind| {
                active
                    .provider
                    .clone()
                    .or_else(|| self.providers.get_for_org(org_id, runtime_kind))
            })
            .ok_or(ChatProviderError::TurnNotRunning)?;
        if !provider.capabilities().supports_interrupt {
            return Err(ChatProviderError::UnsupportedCapability("interrupt"));
        }
        provider
            .interrupt_turn(session_id, &active.turn_id, reason)
            .await?;
        active.interrupt_acknowledged.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn finalize_lost_claim(&self, owner: &OwnerService, turn: &AgentChatTurnRecord) {
        // A peer may already have completed the turn or reclaimed a newer generation.
        if let Err(err) = self
            .finalize_orphan(
                owner,
                &turn.org_id,
                &turn.session_id,
                &turn.id,
                CHAT_LEASE_LOST,
            )
            .await
            && !matches!(err, OwnerError::Conflict(_))
        {
            tracing::warn!(turn_id = %turn.id, error = ?err, "failed to finalize lost chat lease");
        }
    }

    async fn stop_unowned_turn(
        &self,
        owner: &OwnerService,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<AgentChatTurnRecord, OwnerError> {
        match self
            .finalize_orphan(owner, org_id, session_id, turn_id, reason)
            .await
        {
            Err(OwnerError::Conflict(super::backend::CHAT_TURN_NOT_ORPHANED)) => {
                // A live peer must retain the running slot until its provider has stopped.
                self.persist_turn_interrupt(owner, org_id, session_id, turn_id, reason)
                    .await
            }
            result => result,
        }
    }

    /// Record a Stop so completion and requeue both honor it. A worker that is shutting
    /// down may already have returned the turn to the queue, where it is cancelled instead.
    async fn persist_turn_interrupt(
        &self,
        owner: &OwnerService,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<AgentChatTurnRecord, OwnerError> {
        let backend = owner.backend();
        match backend
            .request_chat_turn_interrupt(org_id, session_id, turn_id, reason)
            .await
        {
            Err(err @ OwnerError::Conflict(super::backend::CHAT_TURN_NOT_RUNNING)) => match backend
                .cancel_queued_chat_turn(org_id, session_id, turn_id, reason)
                .await?
            {
                Some((turn, event)) => {
                    self.publish_cancelled_turn(owner, &turn, event).await;
                    Ok(turn)
                }
                None => Err(err),
            },
            result => result,
        }
    }

    /// Record a Stop on a turn that a local worker is claiming or requeuing. The turn can
    /// move from queued to running between the two writes of one attempt, so neither
    /// applies. Returns an unfinished turn only once its Stop is stored.
    async fn persist_handoff_interrupt(
        &self,
        owner: &OwnerService,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<AgentChatTurnRecord, OwnerError> {
        const ATTEMPTS: usize = 3;
        let mut attempt = 1;
        loop {
            let err = match self
                .persist_turn_interrupt(owner, org_id, session_id, turn_id, reason)
                .await
            {
                Err(err @ OwnerError::Conflict(super::backend::CHAT_TURN_NOT_RUNNING)) => err,
                result => return result,
            };
            // The turn may have finished, or its worker may have stored this Stop already.
            if let Some(latest) = owner
                .backend()
                .get_chat_turn(org_id, session_id, turn_id)
                .await?
                .filter(|t| t.status.is_terminal() || t.interrupt_requested_at.is_some())
            {
                return Ok(latest);
            }
            if attempt == ATTEMPTS {
                return Err(err);
            }
            attempt += 1;
        }
    }

    async fn publish_cancelled_turn(
        &self,
        owner: &OwnerService,
        turn: &AgentChatTurnRecord,
        event: AgentChatEventRecord,
    ) {
        self.notify_waiting_session(&turn.org_id, &turn.session_id);
        self.publish_session_event(&format_chat_event(event));
        // The cancellation is committed. A failed refresh only costs the org stream its hint.
        if let Ok(Some(session)) = owner
            .backend()
            .get_chat_session(&turn.org_id, &turn.session_id)
            .await
        {
            self.publish_org_event(org_event_from_session(
                &session,
                "turn_interrupted",
                Some(turn.id.clone()),
                Some(ChatTurnStatus::Interrupted),
            ));
        }
    }

    async fn finalize_orphan(
        &self,
        owner: &OwnerService,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<AgentChatTurnRecord, OwnerError> {
        let backend = owner.backend();
        let (updated_session, updated_turn, _, event) = backend
            .complete_chat_turn_checked(
                &CompleteChatTurnInput {
                    org_id: org_id.clone(),
                    session_id: session_id.clone(),
                    turn_id: turn_id.clone(),
                    status: ChatTurnStatus::Interrupted,
                    agent_message: None,
                    checkpoint_ref: None,
                    error_summary: Some(reason.to_string()),
                    mark_needs_attention: false,
                },
                true,
                None,
            )
            .await?;

        self.publish_committed_turn(updated_session, &updated_turn, event);
        Ok(updated_turn)
    }

    async fn verify_session_mutable_for_steer(
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<(), OwnerError> {
        let Some(session) = backend.get_chat_session(org_id, session_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        if session.status.is_archived() {
            return Err(OwnerError::Conflict(
                "cannot steer a turn on an archived chat session",
            ));
        }
        if let Some(ref pid) = session.product_id
            && let Some(prod) = backend.get_product(org_id, pid).await?
            && prod.product.status().is_archived()
        {
            return Err(OwnerError::Conflict(
                "cannot steer a turn under an archived product",
            ));
        }
        let Some(agent) = backend.get_agent(org_id, &session.agent_id).await? else {
            return Err(OwnerError::NotFound("agent not found in organization"));
        };
        if agent.status() == AgentStatus::Disabled {
            return Err(OwnerError::Conflict(
                "cannot steer a turn with a disabled agent",
            ));
        }
        Ok(())
    }

    fn publish_session_event(&self, item: &AgentChatEventItem) {
        let sender = {
            let map = self.session_buses.lock().unwrap_or_else(|e| e.into_inner());
            map.get(&(item.org_id.clone(), item.session_id.clone()))
                .cloned()
        };
        if let Some(tx) = sender {
            let _ = tx.send(item.clone());
        }
    }

    fn publish_org_event(&self, mut event: OrgChatStreamEvent) {
        let live_pending = self.pending_session_approval_count(&event.org_id, &event.session_id);
        if live_pending > 0 {
            event.pending_approval_count =
                event.pending_approval_count.saturating_add(live_pending);
            event.needs_attention = true;
        }
        let _ = self.org_bus.send(event);
    }

    /// `POST /api/v1/chat/sessions/{session_id}/turns`
    pub async fn submit_turn(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
        req: CreateChatTurnRequest,
    ) -> Result<CreateChatTurnResponse, OwnerError> {
        let content = validate_chat_message_content(&req.content).map_err(|err| match err {
            dispatch_core::ChatError::EmptyField { .. } => {
                OwnerError::BadRequest("message content must not be empty")
            }
            dispatch_core::ChatError::TooLong { .. } => {
                OwnerError::BadRequest("message content exceeds maximum length")
            }
            _ => OwnerError::BadRequest("invalid chat message content"),
        })?;

        let Some((org_id, org_name)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };

        let (redacted_content, _) = ai_service.redact_text(&content);
        let safe_content = truncate_utf8_bytes(
            redacted_content.replace('\0', "").trim(),
            dispatch_core::MAX_CHAT_MESSAGE_CONTENT_LEN,
        );
        if safe_content.is_empty() {
            return Err(OwnerError::BadRequest("message content must not be empty"));
        }

        if self
            .session_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(org_id.clone(), session_id.clone()))
            == Some(&SessionSlotKind::ExclusiveNonDraining)
        {
            return Err(OwnerError::Conflict(
                "another exclusive session operation is already in progress for this session",
            ));
        }

        if req.mode == ChatTurnMode::Steer {
            Self::verify_session_mutable_for_steer(owner.backend().as_ref(), &org_id, session_id)
                .await?;
            let active = {
                let st = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
                st.turns.get(&(org_id.clone(), session_id.clone())).cloned()
            };
            let Some(active) = active else {
                return Err(OwnerError::Conflict(
                    "cannot steer chat session: no turn is currently running",
                ));
            };
            let Some(runtime_kind) = active.runtime_kind else {
                return Err(OwnerError::Conflict(
                    "target chat turn is still initializing and cannot be steered yet",
                ));
            };
            let Some(provider) = active
                .provider
                .clone()
                .or_else(|| self.providers.get_for_org(&org_id, runtime_kind))
            else {
                return Err(OwnerError::Conflict(
                    "runtime provider is not registered for mid-turn steer",
                ));
            };
            if !provider.capabilities().supports_steer {
                return Err(OwnerError::Conflict(
                    "runtime provider does not support mid-turn steer",
                ));
            }
            provider
                .steer_turn(session_id, &active.turn_id, &safe_content)
                .await
                .map_err(map_provider_control_err)?;

            let turn_id = ChatTurnId::new(generate_random_hex_id("turn_")?)
                .map_err(|_| OwnerError::Internal)?;
            let owner_msg_id = ChatMessageId::new(generate_random_hex_id("cmsg_")?)
                .map_err(|_| OwnerError::Internal)?;

            let (session_rec, owner_msg, turn_rec) = owner
                .backend()
                .enqueue_chat_turn(&EnqueueChatTurnInput {
                    turn_id,
                    owner_message_id: owner_msg_id,
                    org_id: org_id.clone(),
                    session_id: session_id.clone(),
                    mode: ChatTurnMode::Steer,
                    initial_status: ChatTurnStatus::Completed,
                    content: safe_content,
                })
                .await?;

            self.publish_org_event(org_event_from_session(
                &session_rec,
                "turn_steered",
                Some(turn_rec.id.clone()),
                Some(turn_rec.status),
            ));

            let mut summary = owner.format_chat_session(&org_id, &session_rec).await?;
            self.enrich_session_summary(&mut summary);
            return Ok(CreateChatTurnResponse {
                session: summary,
                turn: format_chat_turn(turn_rec),
                owner_message: format_chat_message(owner_msg),
            });
        }

        let turn_id =
            ChatTurnId::new(generate_random_hex_id("turn_")?).map_err(|_| OwnerError::Internal)?;
        let owner_msg_id = ChatMessageId::new(generate_random_hex_id("cmsg_")?)
            .map_err(|_| OwnerError::Internal)?;

        let (session_rec, owner_msg, turn_rec) = owner
            .backend()
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id,
                owner_message_id: owner_msg_id,
                org_id: org_id.clone(),
                session_id: session_id.clone(),
                mode: ChatTurnMode::Send,
                initial_status: ChatTurnStatus::Queued,
                content: safe_content,
            })
            .await?;

        self.publish_org_event(org_event_from_session(
            &session_rec,
            "turn_queued",
            Some(turn_rec.id.clone()),
            Some(turn_rec.status),
        ));

        self.ensure_session_worker_running(
            owner.clone(),
            auth.clone(),
            ai_service.clone(),
            org_id.clone(),
            org_name,
            session_id.clone(),
        );

        let mut summary = owner.format_chat_session(&org_id, &session_rec).await?;
        self.enrich_session_summary(&mut summary);
        Ok(CreateChatTurnResponse {
            session: summary,
            turn: format_chat_turn(turn_rec),
            owner_message: format_chat_message(owner_msg),
        })
    }

    /// `GET /api/v1/chat/sessions/{session_id}/turns`
    pub async fn list_turns(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
        limit: Option<usize>,
        before_turn_seq: Option<i64>,
    ) -> Result<ChatTurnListResponse, OwnerError> {
        if let Some(cursor) = before_turn_seq
            && cursor <= 0
        {
            return Err(OwnerError::BadRequest(
                "before_turn_seq must be greater than 0",
            ));
        }
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        if owner
            .backend()
            .get_chat_session(&org_id, session_id)
            .await?
            .is_none()
        {
            return Err(OwnerError::NotFound("chat session not found"));
        }
        let (turns_raw, has_more) = if limit.is_some() || before_turn_seq.is_some() {
            let clamped = limit.unwrap_or(30).clamp(1, 200);
            owner
                .backend()
                .list_chat_turns_page(&org_id, session_id, clamped, before_turn_seq)
                .await?
        } else {
            let all = owner
                .backend()
                .list_chat_turns_for_session(&org_id, session_id)
                .await?;
            (all, false)
        };
        let turns: Vec<AgentChatTurnItem> = turns_raw.into_iter().map(format_chat_turn).collect();
        let oldest_turn_seq = turns.first().map(|t| t.turn_seq);
        Ok(ChatTurnListResponse {
            session_id: session_id.clone(),
            turns,
            has_more,
            oldest_turn_seq,
        })
    }

    /// `POST /api/v1/chat/sessions/{session_id}/turns/{turn_id}/steer`
    pub async fn steer_turn(
        &self,
        owner: &OwnerService,
        ai_service: &WorkspaceAiService,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        req: SteerChatTurnRequest,
    ) -> Result<SteerChatTurnResponse, OwnerError> {
        let content = validate_chat_message_content(&req.content).map_err(|err| match err {
            dispatch_core::ChatError::EmptyField { .. } => {
                OwnerError::BadRequest("steer content must not be empty")
            }
            dispatch_core::ChatError::TooLong { .. } => {
                OwnerError::BadRequest("steer content exceeds maximum length")
            }
            _ => OwnerError::BadRequest("invalid steer content"),
        })?;
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        Self::verify_session_mutable_for_steer(owner.backend().as_ref(), &org_id, session_id)
            .await?;
        let Some(turn) = owner
            .backend()
            .get_chat_turn(&org_id, session_id, turn_id)
            .await?
        else {
            return Err(OwnerError::NotFound("chat turn not found"));
        };
        if turn.status != ChatTurnStatus::Running {
            return Err(OwnerError::Conflict(
                "only an actively running chat turn can be steered",
            ));
        }

        let active = {
            let st = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            st.turns.get(&(org_id.clone(), session_id.clone())).cloned()
        };
        let Some(active) = active.filter(|a| &a.turn_id == turn_id) else {
            return Err(OwnerError::Conflict(
                "target chat turn is not actively running on this server",
            ));
        };
        let Some(runtime_kind) = active.runtime_kind else {
            return Err(OwnerError::Conflict(
                "target chat turn is still initializing and cannot be steered yet",
            ));
        };
        let Some(provider) = active
            .provider
            .clone()
            .or_else(|| self.providers.get_for_org(&org_id, runtime_kind))
        else {
            return Err(OwnerError::Conflict(
                "runtime provider is not registered for mid-turn steer",
            ));
        };
        if !provider.capabilities().supports_steer {
            return Err(OwnerError::Conflict(
                "runtime provider does not support mid-turn steer",
            ));
        }

        let (redacted_content, _) = ai_service.redact_text(&content);
        let safe_content = truncate_utf8_bytes(
            redacted_content.replace('\0', "").trim(),
            dispatch_core::MAX_CHAT_MESSAGE_CONTENT_LEN,
        );

        provider
            .steer_turn(session_id, turn_id, &safe_content)
            .await
            .map_err(map_provider_control_err)?;

        let steer_turn_id =
            ChatTurnId::new(generate_random_hex_id("turn_")?).map_err(|_| OwnerError::Internal)?;
        let owner_msg_id = ChatMessageId::new(generate_random_hex_id("cmsg_")?)
            .map_err(|_| OwnerError::Internal)?;

        let (session_rec, owner_msg, steer_turn_rec) = owner
            .backend()
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id: steer_turn_id,
                owner_message_id: owner_msg_id,
                org_id: org_id.clone(),
                session_id: session_id.clone(),
                mode: ChatTurnMode::Steer,
                initial_status: ChatTurnStatus::Completed,
                content: safe_content,
            })
            .await?;

        self.publish_org_event(org_event_from_session(
            &session_rec,
            "turn_steered",
            Some(turn_id.clone()),
            Some(ChatTurnStatus::Running),
        ));

        let mut summary = owner.format_chat_session(&org_id, &session_rec).await?;
        self.enrich_session_summary(&mut summary);
        Ok(SteerChatTurnResponse {
            session: summary,
            target_turn_id: turn_id.clone(),
            steer_turn: format_chat_turn(steer_turn_rec),
            owner_message: format_chat_message(owner_msg),
            delivered: true,
        })
    }

    /// `POST /api/v1/chat/sessions/{session_id}/turns/{turn_id}/interrupt`
    pub async fn interrupt_turn(
        &self,
        owner: &OwnerService,
        ai_service: &WorkspaceAiService,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        req: InterruptChatTurnRequest,
    ) -> Result<InterruptChatTurnResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        let Some(turn) = owner
            .backend()
            .get_chat_turn(&org_id, session_id, turn_id)
            .await?
        else {
            return Err(OwnerError::NotFound("chat turn not found"));
        };
        if turn.status.is_terminal() {
            return Err(OwnerError::Conflict("chat turn is already terminal"));
        }

        let raw_reason = req
            .reason
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Interrupted by owner");
        let (redacted_reason, _) = ai_service.redact_text(raw_reason);
        let safe_reason: String = redacted_reason
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .take(256)
            .collect();

        if turn.status == ChatTurnStatus::Queued
            && let Some((cancelled, persisted)) = owner
                .backend()
                .cancel_queued_chat_turn(&org_id, session_id, turn_id, &safe_reason)
                .await?
        {
            self.publish_cancelled_turn(owner, &cancelled, persisted)
                .await;
            return Ok(InterruptChatTurnResponse {
                turn: format_chat_turn(cancelled),
                interrupt_requested: true,
            });
        }

        // Running turn interrupt path.
        enum InterruptLookup {
            Active(ActiveTurnControl),
            DrainingHandoff,
            Orphaned,
        }
        let key = (org_id.clone(), session_id.clone());
        let lookup = {
            let mut st = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ctrl) = st.turns.get(&key).filter(|a| &a.turn_id == turn_id) {
                InterruptLookup::Active(ctrl.clone())
            } else if st.claiming_sessions.contains(&key) {
                // Atomically record a pending interrupt under `active_turns` so the claiming
                // worker consumes it immediately when moving the claimed turn into `turns`, or
                // finalizes any still-running orphaned turn if nothing was claimed.
                st.pending_interrupts.insert(
                    (org_id.clone(), session_id.clone(), turn_id.clone()),
                    safe_reason.clone(),
                );
                InterruptLookup::DrainingHandoff
            } else {
                InterruptLookup::Orphaned
            }
        };
        match lookup {
            InterruptLookup::Active(active) => {
                // Fence completion and requeue before the provider can react.
                let persisted = self
                    .persist_turn_interrupt(owner, &org_id, session_id, turn_id, &safe_reason)
                    .await;
                let reason = persisted
                    .as_ref()
                    .ok()
                    .and_then(|stopped| stopped.interrupt_reason.clone())
                    .unwrap_or(safe_reason);
                // The worker may have attached its provider while the request was stored.
                let active = self
                    .active_turn(&org_id, session_id, turn_id)
                    .unwrap_or(active);
                if active.request_interrupt(&reason) {
                    self.notify_waiting_session(&org_id, session_id);
                }
                // Stop the local provider even if storage failed or the turn already closed.
                // Repeated Stops reach it too, because an earlier one may have been rejected.
                if let Err(err) = self
                    .interrupt_provider(&org_id, session_id, &active, &reason)
                    .await
                {
                    tracing::debug!(%turn_id, error = %err, "chat interrupt not accepted yet");
                }
                let latest = owner
                    .backend()
                    .get_chat_turn(&org_id, session_id, turn_id)
                    .await?
                    .unwrap_or(turn);
                // Losing the race to a finished turn is fine. Never acknowledge a Stop that
                // an active turn did not record.
                if let Err(err) = persisted
                    && !latest.status.is_terminal()
                {
                    return Err(err);
                }
                Ok(InterruptChatTurnResponse {
                    turn: format_chat_turn(latest),
                    interrupt_requested: true,
                })
            }
            InterruptLookup::DrainingHandoff => {
                // A live draining worker owns this session (e.g., transitioning between claim
                // and active registration). Do not finalize it as orphaned out from under the worker.
                // Record the Stop here too, in case the worker exits before consuming it.
                let recorded = self
                    .persist_handoff_interrupt(owner, &org_id, session_id, turn_id, &safe_reason)
                    .await;
                // The worker needs the pending entry only for a recorded Stop on a live turn.
                if !recorded
                    .as_ref()
                    .is_ok_and(|latest| !latest.status.is_terminal())
                {
                    let mut st = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
                    st.pending_interrupts.remove(&(
                        org_id.clone(),
                        session_id.clone(),
                        turn_id.clone(),
                    ));
                }
                Ok(InterruptChatTurnResponse {
                    turn: format_chat_turn(recorded?),
                    interrupt_requested: true,
                })
            }
            InterruptLookup::Orphaned => {
                let updated = self
                    .stop_unowned_turn(owner, &org_id, session_id, turn_id, &safe_reason)
                    .await?;
                Ok(InterruptChatTurnResponse {
                    turn: format_chat_turn(updated),
                    interrupt_requested: true,
                })
            }
        }
    }

    /// `GET /api/v1/chat/sessions/{session_id}/events`
    pub async fn list_events(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
        since_seq: i64,
        exclude_deltas: bool,
    ) -> Result<ChatEventsListResponse, OwnerError> {
        if since_seq < 0 {
            return Err(OwnerError::BadRequest("since_seq must be non-negative"));
        }
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        let Some(session) = owner
            .backend()
            .get_chat_session(&org_id, session_id)
            .await?
        else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        let (raw_events, max_event_seq) = owner
            .backend()
            .list_chat_events_since_filtered(&org_id, session_id, since_seq, exclude_deltas)
            .await?;
        let events: Vec<AgentChatEventItem> =
            raw_events.into_iter().map(format_chat_event).collect();
        let latest_seq = session
            .latest_event_seq
            .max(max_event_seq)
            .max(events.last().map(|e| e.seq).unwrap_or(0));
        Ok(ChatEventsListResponse {
            session_id: session_id.clone(),
            events,
            latest_seq,
        })
    }

    /// `POST /api/v1/chat/sessions/{session_id}/read`
    pub async fn mark_session_read(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
        req: MarkChatSessionReadRequest,
    ) -> Result<MarkChatSessionReadResponse, OwnerError> {
        if let Some(seq) = req.read_seq
            && seq < 0
        {
            return Err(OwnerError::BadRequest("read_seq must be non-negative"));
        }
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        let Some(updated) = owner
            .backend()
            .mark_chat_session_read(&org_id, session_id, req.read_seq)
            .await?
        else {
            return Err(OwnerError::NotFound("chat session not found"));
        };

        self.publish_org_event(org_event_from_session(&updated, "session_read", None, None));
        let mut summary = owner.format_chat_session(&org_id, &updated).await?;
        self.enrich_session_summary(&mut summary);
        Ok(MarkChatSessionReadResponse { session: summary })
    }

    /// `POST /api/v1/chat/sessions/{session_id}/compact` — acquires the exclusive per-session slot,
    /// invokes harness-native context compaction when supported by the active provider (falling
    /// back automatically to server-side summary compaction + eviction when unsupported or expired),
    /// records a durable `context_compacted` boundary event, and broadcasts updated context
    /// telemetry over SSE.
    pub async fn compact_session(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
    ) -> Result<CompactChatSessionResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        let Some(session_rec) = owner
            .backend()
            .get_chat_session(&org_id, session_id)
            .await?
        else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        if session_rec.status.is_archived() {
            return Err(OwnerError::Conflict(
                "cannot compact an archived chat session",
            ));
        }
        if let Some(ref pid) = session_rec.product_id
            && let Some(prod) = owner.backend().get_product(&org_id, pid).await?
            && prod.product.status().is_archived()
        {
            return Err(OwnerError::Conflict(
                "cannot compact a chat session under an archived product",
            ));
        }
        let agent = owner
            .backend()
            .get_agent(&org_id, &session_rec.agent_id)
            .await?;
        if let Some(ref agent) = agent
            && agent.status() == dispatch_core::AgentStatus::Disabled
        {
            return Err(OwnerError::Conflict(
                "cannot compact a chat session with a disabled agent",
            ));
        }

        // Hold the exclusive non-draining per-session slot across compaction so no concurrent
        // turn submission or session worker can run against a half-reset provider handle.
        let key = (org_id.clone(), session_id.clone());
        {
            let mut slots = self.session_slots.lock().unwrap_or_else(|e| e.into_inner());
            if slots.contains_key(&key) {
                return Err(OwnerError::Conflict(
                    "cannot compact chat context while a session worker is active",
                ));
            }
            slots.insert(key.clone(), SessionSlotKind::ExclusiveNonDraining);
        }
        let _compact_slot_guard = SessionWorkerGuard {
            session_slots: Arc::clone(&self.session_slots),
            slot_released: Arc::clone(&self.slot_released),
            key,
            released: false,
        };

        // Read all messages BEFORE checking active turns so the compaction cursor and summary
        // are captured consistently under the exclusive non-draining session slot.
        let all_messages = owner
            .backend()
            .list_chat_messages_for_session(&org_id, session_id)
            .await?;

        let turns = owner
            .backend()
            .list_chat_turns_for_session(&org_id, session_id)
            .await?;
        if turns.iter().any(|t| t.status.is_active()) {
            return Err(OwnerError::Conflict(
                "cannot compact chat context while a turn is active",
            ));
        }

        let telemetry_events = owner
            .backend()
            .list_chat_telemetry_events(&org_id, session_id)
            .await?;
        let (existing_usage, _) =
            super::workspace_ops::fold_chat_session_telemetry(&telemetry_events);
        let prev_used = existing_usage.as_ref().map(|u| u.used_tokens).unwrap_or(0);
        let max_tokens = existing_usage
            .as_ref()
            .map(|u| u.max_tokens)
            .filter(|m| *m > 0)
            .unwrap_or(200_000);

        // Attempt harness-native compaction first when a live runtime handle exists and the
        // resolved provider declares `supports_native_compact`. If the persisted handle belongs
        // to a native-compact-capable runtime and provider resolution fails (e.g. auth required,
        // host offline, or unconfigured), fail closed with 503 while preserving the handle rather
        // than silently deleting it via fallback.
        let existing_handle = owner
            .backend()
            .get_chat_runtime_handle(&org_id, session_id)
            .await?;
        let mut native_compaction: Option<(
            ChatSessionCompactOutput,
            AgentChatRuntimeHandleRecord,
        )> = None;
        if let Some(ref agent) = agent
            && let Some(handle_rec) = existing_handle
            && handle_rec.runtime_kind == agent.runtime()
        {
            let runtime_kind = agent.runtime();
            let native_capable_handle = crate::owner::providers::capabilities_for_mode(
                runtime_kind,
                crate::owner::providers::default_mode_for(runtime_kind),
            )
            .supports_native_compact
                || handle_rec
                    .handle_json
                    .get("provider")
                    .and_then(Value::as_str)
                    .is_some_and(|p| p.eq_ignore_ascii_case("codex"));

            let resolved_provider = if let Some(ref hosts) = self.hosts {
                match hosts
                    .resolve_harness_provider_for_agent(owner, &org_id, agent)
                    .await
                {
                    crate::hosts::ResolvedAgentHarness::Resolved(p) => Some(p),
                    crate::hosts::ResolvedAgentHarness::AuthRequired(reason) => {
                        if native_capable_handle {
                            tracing::warn!(
                                org_id = %org_id,
                                session_id = %session_id,
                                reason = %reason,
                                "harness authentication/resolution failed during native compaction; preserving runtime handle"
                            );
                            return Err(OwnerError::ServiceUnavailable(
                                "chat harness authentication is required for context compaction",
                            ));
                        }
                        None
                    }
                    crate::hosts::ResolvedAgentHarness::LegacyFallback => {
                        match self.configured_provider_for_org(&org_id, runtime_kind) {
                            Some(p) => Some(p),
                            None if native_capable_handle => {
                                tracing::warn!(
                                    org_id = %org_id,
                                    session_id = %session_id,
                                    "native-compact-capable harness provider is not configured; preserving runtime handle"
                                );
                                return Err(OwnerError::ServiceUnavailable(
                                    "chat harness provider is not configured for context compaction",
                                ));
                            }
                            None => None,
                        }
                    }
                }
            } else {
                match self.configured_provider_for_org(&org_id, runtime_kind) {
                    Some(p) => Some(p),
                    None if native_capable_handle => {
                        tracing::warn!(
                            org_id = %org_id,
                            session_id = %session_id,
                            "native-compact-capable harness provider is not configured; preserving runtime handle"
                        );
                        return Err(OwnerError::ServiceUnavailable(
                            "chat harness provider is not configured for context compaction",
                        ));
                    }
                    None => None,
                }
            };

            if let Some(provider) = resolved_provider
                && provider.capabilities().supports_native_compact
            {
                match provider
                    .compact_session(ChatSessionCompactRequest {
                        org_id: org_id.clone(),
                        session_id: session_id.clone(),
                        existing_handle: handle_rec.handle_json.clone(),
                        working_directory: session_rec.worktree_path.clone(),
                        timeout: Duration::from_secs(60),
                    })
                    .await
                {
                    Ok(native_out) => {
                        native_compaction = Some((native_out, handle_rec));
                    }
                    Err(ChatProviderError::UnsupportedCapability(cap)) => {
                        tracing::debug!(
                            org_id = %org_id,
                            session_id = %session_id,
                            capability = cap,
                            "harness does not support native compaction; falling back to server-side summary compaction"
                        );
                    }
                    Err(ChatProviderError::HandleExpired { reason }) => {
                        tracing::info!(
                            org_id = %org_id,
                            session_id = %session_id,
                            reason = %reason,
                            "persisted runtime handle expired during native compaction; falling back to server-side summary compaction"
                        );
                    }
                    Err(ChatProviderError::Unconfigured) => {
                        tracing::warn!(
                            org_id = %org_id,
                            session_id = %session_id,
                            "harness provider unconfigured during native compaction; preserving runtime handle"
                        );
                        return Err(OwnerError::ServiceUnavailable(
                            "chat harness provider is not configured for context compaction",
                        ));
                    }
                    Err(err) => {
                        tracing::warn!(
                            org_id = %org_id,
                            session_id = %session_id,
                            error = %err,
                            "native context compaction failed; preserving runtime handle for retry"
                        );
                        return Err(OwnerError::ServiceUnavailable(
                            "chat harness is temporarily unavailable for context compaction",
                        ));
                    }
                }
            }
        }

        let (compacted_used, effective_max_tokens) = match native_compaction.as_ref() {
            Some((native_out, _)) => (
                native_out
                    .used_tokens
                    .unwrap_or((prev_used / 3).min(prev_used)),
                native_out
                    .max_tokens
                    .filter(|m| *m > 0)
                    .unwrap_or(max_tokens),
            ),
            None => ((prev_used / 3).min(prev_used), max_tokens),
        };
        let compacted_at = Utc::now();
        let percent_used = ((compacted_used as f64 / effective_max_tokens as f64) * 100.0)
            .clamp(0.0, 100.0) as f32;

        // Retain the last 4 messages verbatim while summarizing everything earlier into a
        // bounded, secret-redacted compaction summary so subsequent turns keep continuity
        // (and act as a durable safety net if a natively compacted thread later expires).
        const COMPACT_RETAIN_TRAILING_MESSAGES: usize = 4;
        let (to_compact, retained_count) = if all_messages.len() > COMPACT_RETAIN_TRAILING_MESSAGES
        {
            let split = all_messages.len() - COMPACT_RETAIN_TRAILING_MESSAGES;
            (&all_messages[..split], COMPACT_RETAIN_TRAILING_MESSAGES)
        } else {
            (all_messages.as_slice(), 0)
        };
        let compacted_through_message_seq = to_compact.last().map(|m| m.seq);
        let compaction_summary =
            build_compaction_summary(to_compact, retained_count, compacted_through_message_seq);

        // Persist `context_compacted` BEFORE updating or deleting the runtime handle so a failed
        // event append never destroys the live runtime handle without recording the boundary.
        let event = ChatTurnEvent::ContextCompacted {
            used_tokens: compacted_used,
            max_tokens: effective_max_tokens,
            compacted_at,
            summary: Some(compaction_summary),
            compacted_through_message_seq,
            preserve_runtime_handle: native_compaction.is_some(),
        };
        let persisted = owner
            .backend()
            .append_chat_event(&AppendChatEventInput {
                org_id: org_id.clone(),
                session_id: session_id.clone(),
                turn_id: None,
                event_type: event.kind().as_str().to_string(),
                payload_json: event.to_payload_json(),
                mark_needs_attention: false,
            })
            .await?;

        if let Some((native_out, handle_rec)) = native_compaction {
            // Preserve the live runtime handle across native compaction without evicting pooled
            // sessions, refreshing `updated_at` strictly past `persisted.created_at` so the next
            // turn resumes the compacted handle instead of treating it as stale pre-compaction.
            // Propagate any persistence error instead of returning 200 OK with a stale timestamp.
            let preserved_handle = native_out
                .updated_handle
                .filter(|v| v.is_object())
                .unwrap_or(handle_rec.handle_json);
            let refreshed_at =
                Utc::now().max(persisted.created_at + chrono::TimeDelta::milliseconds(1));
            owner
                .backend()
                .upsert_chat_runtime_handle(&AgentChatRuntimeHandleRecord {
                    org_id: org_id.clone(),
                    session_id: session_id.clone(),
                    runtime_kind: handle_rec.runtime_kind,
                    handle_json: preserved_handle,
                    updated_at: refreshed_at,
                })
                .await?;
        } else {
            // Reset the persisted runtime handle and evict any live pooled provider process so the
            // next turn begins with a fresh provider thread context seeded by the compaction summary.
            self.evict_session_runtime(&org_id, session_id).await;
            if let Some(ref hosts) = self.hosts {
                hosts
                    .evict_session_for_agent(owner, &org_id, &session_rec.agent_id, session_id)
                    .await;
            }
            if let Err(err) = owner
                .backend()
                .delete_chat_runtime_handle(&org_id, session_id)
                .await
            {
                tracing::warn!(
                    org_id = %org_id,
                    session_id = %session_id,
                    error = ?err,
                    "failed to delete persisted runtime handle after recording context_compacted"
                );
            }
        }

        let item = format_chat_event(persisted);
        self.publish_session_event(&item);

        // Preserve caught-up read state when the user explicitly triggers compaction.
        let refreshed = if session_rec.last_read_seq >= session_rec.latest_event_seq {
            owner
                .backend()
                .mark_chat_session_read(&org_id, session_id, Some(item.seq))
                .await?
                .unwrap_or(session_rec)
        } else {
            owner
                .backend()
                .get_chat_session(&org_id, session_id)
                .await?
                .unwrap_or(session_rec)
        };
        self.publish_org_event(org_event_from_session(
            &refreshed,
            "context_compacted",
            None,
            None,
        ));
        let mut summary = owner.format_chat_session(&org_id, &refreshed).await?;
        self.enrich_session_summary(&mut summary);
        Ok(CompactChatSessionResponse {
            session: summary,
            context_usage: ChatContextUsage {
                used_tokens: compacted_used,
                max_tokens: effective_max_tokens,
                percent_used,
                compacted_at: Some(compacted_at),
            },
        })
    }

    /// `GET /api/v1/chat/sessions/{session_id}/turns/{turn_id}/diff`
    pub async fn get_turn_diff(
        &self,
        owner: &OwnerService,
        ai_service: &WorkspaceAiService,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
    ) -> Result<ChatTurnDiffResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        let Some(session) = owner
            .backend()
            .get_chat_session(&org_id, session_id)
            .await?
        else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        if let Some(agent) = owner
            .backend()
            .get_agent(&org_id, &session.agent_id)
            .await?
            && !crate::hosts::effective_agent_host_id(&agent).is_local()
        {
            return Err(OwnerError::Conflict(
                "Repository-bound git diff is not supported for linked remote host sessions.",
            ));
        }
        let Some(turn) = owner
            .backend()
            .get_chat_turn(&org_id, session_id, turn_id)
            .await?
        else {
            return Err(OwnerError::NotFound("chat turn not found"));
        };
        let Some(ref worktree_path) = session.worktree_path else {
            return Err(OwnerError::Conflict(
                "chat session does not have an isolated Git worktree",
            ));
        };
        let Some(ref checkpoint_ref) = turn.checkpoint_ref else {
            return Err(OwnerError::Conflict(
                "chat turn does not have a recorded Git checkpoint",
            ));
        };

        let all_turns = owner
            .backend()
            .list_chat_turns_for_session(&org_id, session_id)
            .await?;
        let parent_ref = all_turns
            .iter()
            .filter(|t| t.turn_seq < turn.turn_seq)
            .rev()
            .find_map(|t| t.checkpoint_ref.as_deref());

        let diff = self
            .worktrees
            .diff_checkpoint(
                PathBuf::from(worktree_path).as_path(),
                checkpoint_ref,
                parent_ref,
            )
            .await
            .map_err(map_worktree_err)?;

        let (safe_stat, stat_redacted) = ai_service.redact_text(&diff.stat);
        // Redact secrets BEFORE truncating to `max_diff_bytes` so secrets straddling the
        // truncation boundary are never sliced past redaction.
        let (redacted_diff, diff_redacted) = ai_service.redact_text(&diff.unified_diff);
        let (safe_diff, post_redact_truncated) =
            super::worktree::truncate_utf8_bytes(&redacted_diff, diff.max_diff_bytes);

        Ok(ChatTurnDiffResponse {
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            checkpoint_ref: diff.checkpoint_ref,
            base_ref: diff.base_ref,
            stat: safe_stat,
            unified_diff: safe_diff,
            truncated: diff.truncated || post_redact_truncated,
            redaction_applied: stat_redacted || diff_redacted,
        })
    }

    /// `POST /api/v1/chat/sessions/{session_id}/checkpoints/{turn_id}/rollback`
    pub async fn rollback_checkpoint(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
    ) -> Result<RollbackChatCheckpointResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        let Some(session) = owner
            .backend()
            .get_chat_session(&org_id, session_id)
            .await?
        else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        if let Some(agent) = owner
            .backend()
            .get_agent(&org_id, &session.agent_id)
            .await?
            && !crate::hosts::effective_agent_host_id(&agent).is_local()
        {
            return Err(OwnerError::Conflict(
                "Repository-bound git rollback is not supported for linked remote host sessions.",
            ));
        }
        if session.status.is_archived() {
            return Err(OwnerError::Conflict(
                "cannot roll back checkpoints on an archived chat session",
            ));
        }
        if let Some(ref pid) = session.product_id
            && let Some(prod) = owner.backend().get_product(&org_id, pid).await?
            && prod.product.status().is_archived()
        {
            return Err(OwnerError::Conflict(
                "cannot roll back checkpoints under an archived product",
            ));
        }

        // Hold the exclusive non-draining per-session slot across rollback so no concurrent
        // turn submission, turn worker, or legacy message turn can mutate the worktree mid-rollback.
        let key = (org_id.clone(), session_id.clone());
        {
            let mut slots = self.session_slots.lock().unwrap_or_else(|e| e.into_inner());
            if slots.contains_key(&key) {
                return Err(OwnerError::Conflict(
                    "cannot roll back checkpoint while a session worker is active",
                ));
            }
            slots.insert(key.clone(), SessionSlotKind::ExclusiveNonDraining);
        }
        let _rollback_slot_guard = SessionWorkerGuard {
            session_slots: Arc::clone(&self.session_slots),
            slot_released: Arc::clone(&self.slot_released),
            key,
            released: false,
        };

        let turns = owner
            .backend()
            .list_chat_turns_for_session(&org_id, session_id)
            .await?;
        if turns.iter().any(|t| t.status.is_active()) {
            return Err(OwnerError::Conflict(
                "cannot roll back checkpoint while a turn is queued or running",
            ));
        }
        let Some(target_turn) = turns.iter().find(|t| &t.id == turn_id) else {
            return Err(OwnerError::NotFound("chat turn not found"));
        };
        let Some(ref worktree_path) = session.worktree_path else {
            return Err(OwnerError::Conflict(
                "chat session does not have an isolated Git worktree",
            ));
        };
        let Some(ref checkpoint_ref) = target_turn.checkpoint_ref else {
            return Err(OwnerError::Conflict(
                "target turn does not have a recorded Git checkpoint",
            ));
        };

        // Invalidate before changing files so a storage outage cannot leave a stale
        // resumable conversation attached to a restored workspace.
        owner
            .backend()
            .delete_chat_runtime_handle(&org_id, session_id)
            .await?;
        let restored_sha = self
            .worktrees
            .rollback_to_checkpoint(PathBuf::from(worktree_path).as_path(), checkpoint_ref)
            .await
            .map_err(map_worktree_err)?;

        // Evict any pooled live runtime process (e.g., persistent ACP child) so the next turn
        // does not resume against pre-rollback worktree state.
        self.evict_session_runtime(&org_id, session_id).await;
        if let Some(ref hosts) = self.hosts {
            hosts
                .evict_session_for_agent(owner, &org_id, &session.agent_id, session_id)
                .await;
        }

        let sys_msg_id = ChatMessageId::new(generate_random_hex_id("cmsg_")?)
            .map_err(|_| OwnerError::Internal)?;
        let (updated_session, _) = owner
            .backend()
            .append_agent_chat_reply(&AppendChatMessageInput {
                id: sys_msg_id,
                org_id: org_id.clone(),
                session_id: session_id.clone(),
                role: ChatMessageRole::System,
                content: format!(
                    "Rolled back session worktree to checkpoint `{checkpoint_ref}` (turn {}, commit {restored_sha}).",
                    target_turn.turn_seq
                ),
                model: None,
                status: ChatMessageStatus::Completed,
            })
            .await?;

        let audit_event = owner
            .backend()
            .append_chat_event(&AppendChatEventInput {
                org_id: org_id.clone(),
                session_id: session_id.clone(),
                // The session audit payload identifies the checkpoint's completed turn.
                turn_id: None,
                event_type: "checkpoint_rolled_back".to_string(),
                payload_json: json!({
                    "event_type": "checkpoint_rolled_back",
                    "turn_id": turn_id.as_str(),
                    "turn_seq": target_turn.turn_seq,
                    "checkpoint_ref": checkpoint_ref,
                    "restored_commit_sha": restored_sha,
                }),
                mark_needs_attention: false,
            })
            .await?;
        let ev_item = format_chat_event(audit_event.clone());
        self.publish_session_event(&ev_item);
        self.publish_org_event(org_event_from_session(
            &updated_session,
            "checkpoint_rolled_back",
            Some(turn_id.clone()),
            None,
        ));

        let mut summary = owner.format_chat_session(&org_id, &updated_session).await?;
        self.enrich_session_summary(&mut summary);
        Ok(RollbackChatCheckpointResponse {
            session: summary,
            turn_id: turn_id.clone(),
            checkpoint_ref: checkpoint_ref.clone(),
            restored_commit_sha: restored_sha,
            audit_event_seq: audit_event.seq,
        })
    }

    /// Terminates and evicts any pooled live harness runtime process bound to `(org_id, session_id)`
    /// (called on session archive, autonomy change, or worktree checkpoint rollback).
    pub async fn evict_session_runtime(&self, org_id: &OrgId, session_id: &ChatSessionId) {
        self.providers.evict_session(org_id, session_id).await;
    }

    /// `POST /api/v1/chat/sessions/{session_id}/approvals/{decision_card_id}/resolve`
    ///
    /// Resolves either a live session-scoped approval (workspace / non-repo chats) OR a DB-backed
    /// Decision Inbox card linked to `session_id`, waking any paused local or remote harness turn.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_chat_approval(
        &self,
        owner: &OwnerService,
        ai_service: &WorkspaceAiService,
        principal: &OwnerPrincipal,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
        decision_card_id: &DecisionCardId,
        req: ResolveChatApprovalRequest,
    ) -> Result<ResolveChatApprovalResponse, OwnerError> {
        let body_org = req
            .org_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let query_org = requested_org_id.map(str::trim).filter(|s| !s.is_empty());
        if let (Some(b), Some(q)) = (body_org, query_org)
            && b != q
        {
            return Err(OwnerError::BadRequest(
                "org_id in query and body must match",
            ));
        }
        let effective_org = body_org.or(query_org);
        let Some((org_id, _)) = owner.resolve_org(effective_org).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        let Some(session_rec) = owner
            .backend()
            .get_chat_session(&org_id, session_id)
            .await?
        else {
            return Err(OwnerError::NotFound("chat session not found"));
        };

        enum SessionApprovalClaim {
            Claimed {
                turn_id: ChatTurnId,
                guard: ResolvingApprovalGuard,
            },
            Wait(Arc<Notify>),
            AlreadyTerminal,
            NotFound,
        }

        let key = (org_id.clone(), session_id.clone(), decision_card_id.clone());
        let claim = loop {
            let step = {
                let mut map = self
                    .pending_session_approvals
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                match map.get_mut(&key) {
                    Some(entry) => match &entry.state {
                        SessionApprovalState::Pending { .. } => {
                            let done = Arc::new(Notify::new());
                            let prev = std::mem::replace(
                                &mut entry.state,
                                SessionApprovalState::Resolving {
                                    done: Arc::clone(&done),
                                },
                            );
                            let SessionApprovalState::Pending { tx } = prev else {
                                unreachable!("matched Pending above");
                            };
                            SessionApprovalClaim::Claimed {
                                turn_id: entry.turn_id.clone(),
                                guard: ResolvingApprovalGuard {
                                    map: Arc::clone(&self.pending_session_approvals),
                                    key: key.clone(),
                                    tx: Some(tx),
                                    done,
                                },
                            }
                        }
                        SessionApprovalState::Resolving { done } => {
                            SessionApprovalClaim::Wait(Arc::clone(done))
                        }
                        SessionApprovalState::Resolved | SessionApprovalState::Cancelled => {
                            SessionApprovalClaim::AlreadyTerminal
                        }
                    },
                    None => SessionApprovalClaim::NotFound,
                }
            };
            match step {
                SessionApprovalClaim::Wait(done) => {
                    let notified = done.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    let still_resolving = {
                        let map = self
                            .pending_session_approvals
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        map.get(&key).is_some_and(|e| {
                            matches!(
                                &e.state,
                                SessionApprovalState::Resolving { done: cur }
                                    if Arc::ptr_eq(cur, &done)
                            )
                        })
                    };
                    if still_resolving {
                        notified.await;
                    }
                }
                other => break other,
            }
        };

        match claim {
            SessionApprovalClaim::Wait(_) => unreachable!("Wait handled in loop"),
            SessionApprovalClaim::AlreadyTerminal => Err(OwnerError::Conflict(
                "approval request has already been resolved",
            )),
            SessionApprovalClaim::Claimed { turn_id, guard } => {
                let safe_note = req.note.as_deref().and_then(|raw| {
                    let (redacted, _) = ai_service.redact_text(raw);
                    let clean = truncate_utf8_bytes(redacted.replace('\0', "").trim(), 256);
                    (!clean.is_empty()).then_some(clean)
                });
                let resolution = if req.approve {
                    "approved".to_string()
                } else {
                    "rejected".to_string()
                };
                let was_caught_up = session_rec.last_read_seq >= session_rec.latest_event_seq;
                let baseline_seq = session_rec.latest_event_seq;

                // Append durable `ApprovalResolved`, commit `Resolved` + `waiter_claimed_by_owner`,
                // publish the session event, wake the paused harness, and notify `Resolving`
                // waiters inside a cancellation-shielded `tokio::spawn` task so dropping the outer
                // HTTP future after Postgres commits can NEVER roll back a committed resolution.
                // On a genuine DB error or panic, `guard`'s `Drop` restores `Pending { tx }` (or
                // `Cancelled` if the harness waiter already dropped) and calls `done.notify_waiters()`.
                let ev = ChatTurnEvent::ApprovalResolved {
                    decision_card_id: Some(decision_card_id.clone()),
                    approved: req.approve,
                    resolution: resolution.clone(),
                    reason: safe_note.clone(),
                };
                let event_input = AppendChatEventInput {
                    org_id: org_id.clone(),
                    session_id: session_id.clone(),
                    turn_id: Some(turn_id),
                    event_type: ev.kind().as_str().to_string(),
                    payload_json: ev.to_payload_json(),
                    mark_needs_attention: false,
                };
                let decision = if req.approve {
                    ChatApprovalDecision::Approved {
                        decision_card_id: decision_card_id.clone(),
                        resolution: resolution.clone(),
                    }
                } else {
                    ChatApprovalDecision::Rejected {
                        decision_card_id: Some(decision_card_id.clone()),
                        resolution: resolution.clone(),
                        reason: safe_note,
                    }
                };
                let commit_backend = Arc::clone(owner.backend());
                let commit_engine = self.clone();
                let commit_org_id = org_id.clone();
                let commit_session_id = session_id.clone();
                tokio::spawn(async move {
                    #[cfg(test)]
                    commit_engine.pause_approval_resolve_append().await;
                    #[cfg(test)]
                    let injected_err = {
                        let mut rem = commit_engine
                            .test_fail_session_approval_resolve_append_remaining
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        if *rem > 0 {
                            *rem -= 1;
                            true
                        } else {
                            false
                        }
                    };
                    #[cfg(not(test))]
                    let injected_err = false;

                    let persisted = if injected_err {
                        return Err(OwnerError::Internal);
                    } else {
                        commit_backend.append_chat_event(&event_input).await?
                    };

                    let (tx, done) = guard.commit();
                    let item = format_chat_event(persisted);
                    commit_engine.publish_session_event(&item);
                    let _ = tx.send(decision);
                    done.notify_waiters();

                    // Clear session attention & publish org SSE inside the same shielded task
                    // immediately AFTER waking the harness and `Resolving` waiters, so outer HTTP
                    // cancellation can never strand `needs_attention = true` or drop the org event.
                    commit_engine
                        .publish_approval_resolved(
                            commit_backend.as_ref(),
                            &commit_org_id,
                            &commit_session_id,
                            was_caught_up.then_some(baseline_seq),
                            item.seq,
                        )
                        .await;
                    Ok::<(), OwnerError>(())
                })
                .await
                .map_err(|_| OwnerError::Internal)??;

                Ok(ResolveChatApprovalResponse {
                    session_id: session_id.clone(),
                    decision_card_id: decision_card_id.clone(),
                    approved: req.approve,
                    resolution,
                })
            }
            SessionApprovalClaim::NotFound => {
                let Some(card_rec) = owner
                    .backend()
                    .get_decision_card_record(&org_id, decision_card_id)
                    .await?
                else {
                    return Err(OwnerError::NotFound("approval request not found"));
                };
                let linked_session = card_rec
                    .inbox_metadata
                    .get("chat_approval")
                    .and_then(|v| v.get("session_id"))
                    .and_then(Value::as_str);
                if linked_session != Some(session_id.as_str()) {
                    return Err(OwnerError::NotFound("approval request not found"));
                }
                let inbox_req = ResolveInboxCardRequest {
                    action: if req.approve {
                        InboxResolutionAction::Accept
                    } else {
                        InboxResolutionAction::RequestChanges
                    },
                    selected_option: None,
                    note: if req.approve {
                        req.note
                    } else {
                        let trimmed = req.note.as_deref().map(str::trim).filter(|s| !s.is_empty());
                        Some(trimmed.unwrap_or("Rejected from chat").to_string())
                    },
                    terminal_outcome: None,
                };
                owner
                    .resolve_inbox_card(
                        principal,
                        Some(org_id.as_str()),
                        decision_card_id,
                        inbox_req,
                    )
                    .await?;
                if let Ok(Some(resolved_record)) = owner
                    .backend()
                    .get_decision_card_record(&org_id, decision_card_id)
                    .await
                {
                    self.on_decision_card_resolved(owner, &resolved_record)
                        .await;
                }
                let resolution = if req.approve {
                    "approved".to_string()
                } else {
                    "rejected".to_string()
                };
                Ok(ResolveChatApprovalResponse {
                    session_id: session_id.clone(),
                    decision_card_id: decision_card_id.clone(),
                    approved: req.approve,
                    resolution,
                })
            }
        }
    }

    /// Hook invoked after an owner resolves a Decision Inbox card so any chat-linked approval
    /// card emits a durable `ApprovalResolved` event on its chat session stream.
    pub async fn on_decision_card_resolved(
        &self,
        owner: &OwnerService,
        record: &DecisionCardRecord,
    ) {
        let Some(chat_meta) = record
            .inbox_metadata
            .get("chat_approval")
            .and_then(Value::as_object)
        else {
            return;
        };
        let Some(session_id_raw) = chat_meta.get("session_id").and_then(Value::as_str) else {
            return;
        };
        let Ok(session_id) = ChatSessionId::new(session_id_raw) else {
            return;
        };
        let turn_id = chat_meta
            .get("turn_id")
            .and_then(Value::as_str)
            .and_then(|s| ChatTurnId::new(s).ok());
        let is_live_pause = chat_meta
            .get("live_pause")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let org_id = record.card.org_id().clone();

        let (approved, resolution_label, rejection_reason) =
            match record.card.resolution().map(|r| &r.resolution) {
                Some(DecisionResolution::Approved { .. }) => (true, "approved".to_string(), None),
                Some(DecisionResolution::ExactPlanApproved { .. }) => {
                    (true, "exact_plan_approved".to_string(), None)
                }
                Some(DecisionResolution::Answered { answer }) => {
                    let is_request_changes = record
                        .inbox_metadata
                        .get("resolution_action")
                        .and_then(Value::as_str)
                        == Some("request_changes");
                    let selected_is_reject = record
                        .inbox_metadata
                        .get("resolution_selected_option")
                        .and_then(Value::as_str)
                        .is_some_and(|opt| {
                            record
                                .inbox_metadata
                                .get("option_outcomes")
                                .and_then(Value::as_object)
                                .and_then(|outcomes| outcomes.get(opt))
                                .and_then(Value::as_str)
                                .is_some_and(|outcome| outcome.eq_ignore_ascii_case("reject"))
                        });
                    if is_request_changes || selected_is_reject {
                        let reason = record
                            .inbox_metadata
                            .get("resolution_note")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                            .unwrap_or_else(|| answer.clone());
                        (false, "rejected".to_string(), Some(reason))
                    } else {
                        (true, "answered".to_string(), None)
                    }
                }
                Some(DecisionResolution::EscalationResolved { .. }) => {
                    (true, "escalation_resolved".to_string(), None)
                }
                Some(DecisionResolution::HoldReconciled { .. }) => {
                    (true, "hold_reconciled".to_string(), None)
                }
                Some(DecisionResolution::Rejected { reason }) => {
                    (false, "rejected".to_string(), Some(reason.clone()))
                }
                Some(DecisionResolution::Superseded { reason }) => {
                    (false, "superseded".to_string(), Some(reason.clone()))
                }
                Some(DecisionResolution::Expired) => (false, "expired".to_string(), None),
                None => return,
            };

        let safe_rejection_reason = rejection_reason.as_deref().and_then(|r| {
            let redacted =
                String::from_utf8_lossy(&Redactor::new().redact_str(r).redacted_bytes).into_owned();
            let clean = truncate_utf8_bytes(redacted.replace('\0', "").trim(), 512);
            (!clean.is_empty()).then_some(clean)
        });

        // Capture caught-up read state AND baseline event sequence BEFORE appending the
        // resolution, which advances the sequence.
        let (was_caught_up, baseline_seq) = owner
            .backend()
            .get_chat_session(&org_id, &session_id)
            .await
            .ok()
            .flatten()
            .map(|s| (s.last_read_seq >= s.latest_event_seq, s.latest_event_seq))
            .unwrap_or((false, 0));

        // Atomically claim the live approval waiter so a concurrent timeout or cancellation sees
        // that the owner's decision won. For live mid-turn pause cards, if no waiter remains (or
        // the receiver was already dropped), bail out before appending a contradictory
        // `ApprovalResolved` event onto a dead turn's stream.
        let decision = if approved {
            ChatApprovalDecision::Approved {
                decision_card_id: record.card.id().clone(),
                resolution: resolution_label.clone(),
            }
        } else {
            ChatApprovalDecision::Rejected {
                decision_card_id: Some(record.card.id().clone()),
                resolution: resolution_label.clone(),
                reason: safe_rejection_reason.clone(),
            }
        };
        let waiter = {
            let mut map = self
                .pending_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(&(org_id.clone(), record.card.id().clone()))
        };
        match &waiter {
            None if is_live_pause => return,
            Some(tx) if tx.is_closed() => return,
            _ => {}
        }

        let event = ChatTurnEvent::ApprovalResolved {
            decision_card_id: Some(record.card.id().clone()),
            approved,
            resolution: resolution_label,
            reason: safe_rejection_reason,
        };
        let event_input = AppendChatEventInput {
            org_id: org_id.clone(),
            session_id: session_id.clone(),
            // Inbox cards may be resolved after their originating turn has closed.
            turn_id: if is_live_pause { turn_id } else { None },
            event_type: event.kind().as_str().to_string(),
            payload_json: event.to_payload_json(),
            mark_needs_attention: false,
        };
        // Persist the resolution before waking the provider. A turn that exits at once would
        // otherwise commit first and its closed stream would reject the event. The claimed waiter
        // must survive a dropped HTTP request, so this runs in its own task.
        let engine = self.clone();
        let backend = Arc::clone(owner.backend());
        let commit = tokio::spawn(async move {
            #[cfg(test)]
            engine.pause_approval_resolve_append().await;
            match backend.append_chat_event(&event_input).await {
                Ok(persisted) => {
                    let item = format_chat_event(persisted);
                    engine.publish_session_event(&item);
                    engine
                        .publish_approval_resolved(
                            backend.as_ref(),
                            &org_id,
                            &session_id,
                            was_caught_up.then_some(baseline_seq),
                            item.seq,
                        )
                        .await;
                }
                Err(err) => {
                    tracing::warn!(%session_id, error = ?err, "failed to persist chat approval resolution");
                }
            }
            // The card itself is already resolved, so deliver the decision either way.
            if let Some(tx) = waiter {
                let _ = tx.send(decision);
            }
        });
        if let Err(err) = commit.await {
            tracing::error!(error = %err, "chat approval resolution task failed");
        }
    }

    /// Clear the attention raised by a resolved approval and publish the refreshed session.
    /// `baseline_seq` is set only when the owner had read everything before the resolution.
    async fn publish_approval_resolved(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        baseline_seq: Option<i64>,
        resolved_seq: i64,
    ) {
        let cleared = match baseline_seq {
            Some(baseline_seq) => backend
                .clear_chat_session_attention_after_approval(
                    org_id,
                    session_id,
                    baseline_seq,
                    resolved_seq,
                )
                .await
                .ok()
                .flatten(),
            None => None,
        };
        let refreshed = match cleared {
            Some(session) => Some(session),
            None => backend
                .get_chat_session(org_id, session_id)
                .await
                .ok()
                .flatten(),
        };
        if let Some(session) = refreshed {
            self.publish_org_event(org_event_from_session(
                &session,
                "approval_resolved",
                None,
                None,
            ));
        }
    }

    #[cfg(test)]
    async fn pause_approval_resolve_append(&self) {
        let gate = self
            .test_pause_session_approval_resolve_append
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some((entered_tx, release_rx)) = gate {
            let _ = entered_tx.send(());
            let _ = release_rx.await;
        }
    }

    fn ensure_session_worker_running(
        &self,
        owner: OwnerService,
        auth: AuthService,
        ai_service: WorkspaceAiService,
        org_id: OrgId,
        org_name: String,
        session_id: ChatSessionId,
    ) {
        let key = (org_id.clone(), session_id.clone());
        let acquired = {
            let mut slots = self.session_slots.lock().unwrap_or_else(|e| e.into_inner());
            match slots.get(&key) {
                Some(SessionSlotKind::Draining) => return,
                Some(SessionSlotKind::ExclusiveNonDraining) => false,
                None => {
                    slots.insert(key.clone(), SessionSlotKind::Draining);
                    true
                }
            }
        };

        let engine = self.clone();
        tokio::spawn(async move {
            if !acquired {
                loop {
                    let notified = engine.slot_released.notified();
                    tokio::pin!(notified);
                    // Register the waiter BEFORE checking `session_slots` so a concurrent
                    // `notify_waiters()` cannot fire between the check and `.await`.
                    notified.as_mut().enable();
                    {
                        let mut slots = engine
                            .session_slots
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        match slots.get(&key) {
                            Some(SessionSlotKind::Draining) => return,
                            Some(SessionSlotKind::ExclusiveNonDraining) => {}
                            None => {
                                slots.insert(key.clone(), SessionSlotKind::Draining);
                                break;
                            }
                        }
                    }
                    notified.await;
                }
            }
            engine
                .run_session_drain_loop(owner, auth, ai_service, org_id, org_name, session_id)
                .await;
        });
    }

    async fn run_session_drain_loop(
        self,
        owner: OwnerService,
        auth: AuthService,
        ai_service: WorkspaceAiService,
        org_id: OrgId,
        org_name: String,
        session_id: ChatSessionId,
    ) {
        let key = (org_id.clone(), session_id.clone());
        let mut worker_guard = SessionWorkerGuard {
            session_slots: Arc::clone(&self.session_slots),
            slot_released: Arc::clone(&self.slot_released),
            key: key.clone(),
            released: false,
        };
        let mut host_slot_db_retries: u32 = 0;
        let mut claim_retries = 0;

        loop {
            if self.shutting_down.load(Ordering::SeqCst) {
                break;
            }
            // Acquire a per-host FIFO execution slot BEFORE claiming the next queued turn in DB so
            // waiting turns honestly remain `queued` (and cancellable) while other agents occupy
            // the host's concurrency capacity. Fail closed on transient DB errors (retrying with
            // capped exponential backoff instead of stranding queued turns or claiming without a
            // permit) and never allow eligible (Active or Paused) agents to bypass host limits.
            let mut host_slot_permit: Option<HostSlotPermit> = None;
            let mut claim_wait = None;
            let turns = match owner
                .backend()
                .list_chat_turns_for_session(&org_id, &session_id)
                .await
            {
                Ok(turns) => turns,
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        session_id = %session_id,
                        error = ?err,
                        "transient DB error listing turns before host-slot acquisition"
                    );
                    if !self
                        .wait_host_slot_db_backoff(&mut host_slot_db_retries)
                        .await
                    {
                        break;
                    }
                    continue;
                }
            };

            if let Some(remote) = turns.iter().find(|t| t.status == ChatTurnStatus::Running)
                && remote.leased_until.is_some()
            {
                // The backend checks the deadline in the same clock domain as
                // renewal. A skewed worker clock must not defer recovery forever.
                match self
                    .finalize_orphan(
                        &owner,
                        &org_id,
                        &session_id,
                        &remote.id,
                        "Interrupted after chat worker lease expired",
                    )
                    .await
                {
                    Ok(_) => continue,
                    Err(OwnerError::Conflict(_)) => {
                        // Do not repeatedly acquire host permits while a peer holds this session.
                        let shutdown = self.shutdown_notify.notified();
                        tokio::pin!(shutdown);
                        shutdown.as_mut().enable();
                        if self.shutting_down.load(Ordering::SeqCst) {
                            break;
                        }
                        tokio::select! {
                            _ = shutdown => break,
                            _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                        }
                    }
                    Err(err) => {
                        tracing::warn!(turn_id = %remote.id, error = ?err, "unable to check chat turn lease");
                        if !self
                            .wait_host_slot_db_backoff(&mut host_slot_db_retries)
                            .await
                        {
                            break;
                        }
                    }
                }
                continue;
            }

            if let Some(ref hosts) = self.hosts {
                if !turns.iter().any(|t| t.status == ChatTurnStatus::Queued) {
                    // Never fall through to `claim_next_queued_chat_turn` without a host slot.
                    // Drain any orphaned `pending_interrupts`, release the worker slot, and
                    // re-check once so concurrently enqueued turns loop back and acquire a slot.
                    let leftover_pending_interrupts = {
                        let mut st = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
                        let mut matching = Vec::new();
                        st.pending_interrupts.retain(|(o, s, tid), reason| {
                            if o == &key.0 && s == &key.1 {
                                matching.push((tid.clone(), reason.clone()));
                                false
                            } else {
                                true
                            }
                        });
                        matching
                    };
                    for (orphaned_turn_id, reason) in leftover_pending_interrupts {
                        if let Ok(Some(turn_rec)) = owner
                            .backend()
                            .get_chat_turn(&org_id, &session_id, &orphaned_turn_id)
                            .await
                            && turn_rec.status == ChatTurnStatus::Running
                        {
                            let _ = self
                                .stop_unowned_turn(
                                    &owner,
                                    &org_id,
                                    &session_id,
                                    &orphaned_turn_id,
                                    &reason,
                                )
                                .await;
                        }
                    }
                    worker_guard.release();
                    let recheck_res = owner
                        .backend()
                        .list_chat_turns_for_session(&org_id, &session_id)
                        .await;
                    let recheck_failed = recheck_res.is_err();
                    // Fail-closed: if the post-release recheck hits a transient DB error, assume
                    // a turn may have raced in so we never drop the worker and strand it.
                    let has_more = recheck_res
                        .map(|t| t.iter().any(|x| x.status == ChatTurnStatus::Queued))
                        .unwrap_or(true);
                    if has_more {
                        enum IdleRecheckAction {
                            Continue,
                            Break,
                            ScheduleWaiter,
                        }
                        let action = {
                            let mut slots =
                                self.session_slots.lock().unwrap_or_else(|e| e.into_inner());
                            match slots.get(&key) {
                                None => {
                                    slots.insert(key.clone(), SessionSlotKind::Draining);
                                    worker_guard.released = false;
                                    IdleRecheckAction::Continue
                                }
                                Some(SessionSlotKind::Draining) => IdleRecheckAction::Break,
                                Some(SessionSlotKind::ExclusiveNonDraining) => {
                                    IdleRecheckAction::ScheduleWaiter
                                }
                            }
                        };
                        match action {
                            IdleRecheckAction::Continue => {
                                if recheck_failed {
                                    if !self
                                        .wait_host_slot_db_backoff(&mut host_slot_db_retries)
                                        .await
                                    {
                                        break;
                                    }
                                } else {
                                    host_slot_db_retries = 0;
                                }
                                continue;
                            }
                            IdleRecheckAction::Break => break,
                            IdleRecheckAction::ScheduleWaiter => {
                                self.ensure_session_worker_running(
                                    owner, auth, ai_service, org_id, org_name, session_id,
                                );
                                break;
                            }
                        }
                    }
                    break;
                }

                let session_opt = match owner.backend().get_chat_session(&org_id, &session_id).await
                {
                    Ok(session) => session,
                    Err(err) => {
                        tracing::warn!(
                            org_id = %org_id,
                            session_id = %session_id,
                            error = ?err,
                            "transient DB error reading session before host-slot acquisition"
                        );
                        if !self
                            .wait_host_slot_db_backoff(&mut host_slot_db_retries)
                            .await
                        {
                            break;
                        }
                        continue;
                    }
                };

                // Only fall through to `claim_next_queued_chat_turn` without a permit when the
                // session or agent is authoritatively confirmed ineligible (missing, archived, or
                // Disabled) so `claim_next_queued_chat_turn` can interrupt the queued turns.
                if let Some(ref session_rec) = session_opt
                    && !session_rec.status.is_archived()
                {
                    let agent_opt = match owner
                        .backend()
                        .get_agent(&org_id, &session_rec.agent_id)
                        .await
                    {
                        Ok(agent) => agent,
                        Err(err) => {
                            tracing::warn!(
                                org_id = %org_id,
                                session_id = %session_id,
                                error = ?err,
                                "transient DB error reading agent before host-slot acquisition"
                            );
                            if !self
                                .wait_host_slot_db_backoff(&mut host_slot_db_retries)
                                .await
                            {
                                break;
                            }
                            continue;
                        }
                    };

                    if let Some(ref agent) = agent_opt
                        && agent.status() != AgentStatus::Disabled
                    {
                        let host_id = effective_agent_host_id(agent);
                        let (wait_guard, wait_notify) =
                            self.register_session_wait(&key, agent.id());

                        if self.shutting_down.load(Ordering::SeqCst) {
                            break;
                        }

                        // Re-check queued turns, session status, and agent host/status AFTER
                        // registering `wait_notify` so a concurrent cancel/archive/host-reassignment
                        // cannot slip between the initial check and `scheduler.acquire`.
                        let still_queued = match owner
                            .backend()
                            .list_chat_turns_for_session(&org_id, &session_id)
                            .await
                        {
                            Ok(t) => t.iter().any(|x| x.status == ChatTurnStatus::Queued),
                            Err(err) => {
                                tracing::warn!(
                                    org_id = %org_id,
                                    session_id = %session_id,
                                    error = ?err,
                                    "transient DB error re-checking queued turns before host-slot acquisition"
                                );
                                if !self
                                    .wait_host_slot_db_backoff(&mut host_slot_db_retries)
                                    .await
                                {
                                    break;
                                }
                                continue;
                            }
                        };
                        let session_active = match owner
                            .backend()
                            .get_chat_session(&org_id, &session_id)
                            .await
                        {
                            Ok(s) => s.is_some_and(|s| !s.status.is_archived()),
                            Err(err) => {
                                tracing::warn!(
                                    org_id = %org_id,
                                    session_id = %session_id,
                                    error = ?err,
                                    "transient DB error re-checking session before host-slot acquisition"
                                );
                                if !self
                                    .wait_host_slot_db_backoff(&mut host_slot_db_retries)
                                    .await
                                {
                                    break;
                                }
                                continue;
                            }
                        };
                        let agent_same = match owner
                            .backend()
                            .get_agent(&org_id, &session_rec.agent_id)
                            .await
                        {
                            Ok(a) => a.is_some_and(|a| {
                                a.status() != AgentStatus::Disabled
                                    && effective_agent_host_id(&a) == host_id
                            }),
                            Err(err) => {
                                tracing::warn!(
                                    org_id = %org_id,
                                    session_id = %session_id,
                                    error = ?err,
                                    "transient DB error re-checking agent before host-slot acquisition"
                                );
                                if !self
                                    .wait_host_slot_db_backoff(&mut host_slot_db_retries)
                                    .await
                                {
                                    break;
                                }
                                continue;
                            }
                        };

                        if !(still_queued && session_active && agent_same) {
                            host_slot_db_retries = 0;
                            continue;
                        }

                        // Authoritatively read persisted host limit — NEVER collapse a DB error
                        // into `None` (unlimited).
                        let db_limit = match hosts.execution_limit(&owner, &org_id, &host_id).await
                        {
                            Ok(limit) => limit,
                            Err(err) => {
                                tracing::warn!(
                                    org_id = %org_id,
                                    host_id = %host_id,
                                    error = ?err,
                                    "transient DB error reading host concurrency limit"
                                );
                                if !self
                                    .wait_host_slot_db_backoff(&mut host_slot_db_retries)
                                    .await
                                {
                                    break;
                                }
                                continue;
                            }
                        };

                        // All pre-acquire DB checks succeeded cleanly; reset backoff counter.
                        host_slot_db_retries = 0;
                        match hosts
                            .scheduler()
                            .acquire(org_id.clone(), host_id, db_limit, wait_notify.clone())
                            .await
                        {
                            HostSlotAcquireOutcome::Acquired(permit) => {
                                host_slot_permit = Some(permit);
                                claim_wait = Some((wait_guard, wait_notify));
                            }
                            HostSlotAcquireOutcome::Interrupted => {
                                if self.shutting_down.load(Ordering::SeqCst) {
                                    break;
                                }
                                continue;
                            }
                        }
                    }
                }
                host_slot_db_retries = 0;
            }

            // Subscribe before checking shutdown so teardown waits for in-flight claims and requeues.
            let _claim = self.claims.subscribe();
            // Shutdown can also race the async host-slot and backend checks above.
            if self.shutting_down.load(Ordering::SeqCst) {
                break;
            }
            {
                let mut st = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
                st.claiming_sessions.insert(key.clone());
            }
            let mut claim_guard = ClaimingSessionGuard {
                active_turns: Arc::clone(&self.active_turns),
                key: key.clone(),
                disarmed: false,
            };
            let claimed_at = tokio::time::Instant::now();
            let claim_result = owner
                .backend()
                .claim_next_queued_chat_turn(&org_id, &session_id)
                .await;
            let claim_failed = claim_result.is_err();
            let claim_result = match claim_result {
                Ok(res) => {
                    claim_retries = 0;
                    res
                }
                Err(err) => {
                    tracing::error!(
                        org_id = %org_id,
                        session_id = %session_id,
                        error = ?err,
                        "failed to claim next queued chat turn"
                    );
                    ClaimNextChatTurnResult::default()
                }
            };

            // Atomically hand off from `claiming_sessions` to `turns` (consuming any pending
            // interrupt) before any further `.await`, or drain any leftover `pending_interrupts`
            // on the `claimed: None` branch so an orphan interrupt during an active claim is never
            // silently dropped.
            let (claimed_with_interrupt, leftover_pending_interrupts) =
                if let Some(turn) = claim_result.claimed {
                    let mut st = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
                    let pending_reason = st.pending_interrupts.remove(&(
                        org_id.clone(),
                        session_id.clone(),
                        turn.id.clone(),
                    ));
                    let was_pending = pending_reason.is_some();
                    let interrupt_flag = Arc::new(AtomicBool::new(was_pending));
                    let interrupt_reason =
                        Arc::new(StdMutex::new(pending_reason.map(ChatInterrupt::Owner)));
                    st.turns.insert(
                        key.clone(),
                        ActiveTurnControl {
                            turn_id: turn.id.clone(),
                            runtime_kind: None,
                            provider: None,
                            interrupt_requested: Arc::clone(&interrupt_flag),
                            interrupt_reason: Arc::clone(&interrupt_reason),
                            interrupt_acknowledged: Arc::new(AtomicBool::new(false)),
                        },
                    );
                    st.claiming_sessions.remove(&key);
                    st.pending_interrupts
                        .retain(|(o, s, _), _| o != &key.0 || s != &key.1);
                    claim_guard.disarmed = true;
                    (
                        Some((
                            turn,
                            interrupt_flag,
                            interrupt_reason,
                            ActiveTurnGuard {
                                active_turns: Arc::clone(&self.active_turns),
                                key: key.clone(),
                            },
                        )),
                        Vec::new(),
                    )
                } else {
                    let drained = {
                        let mut st = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
                        let mut matching = Vec::new();
                        st.pending_interrupts.retain(|(o, s, tid), reason| {
                            if o == &key.0 && s == &key.1 {
                                matching.push((tid.clone(), reason.clone()));
                                false
                            } else {
                                true
                            }
                        });
                        st.claiming_sessions.remove(&key);
                        matching
                    };
                    claim_guard.disarmed = true;
                    drop(claim_guard);
                    (None, drained)
                };

            for (orphaned_turn_id, reason) in leftover_pending_interrupts {
                if let Ok(Some(turn_rec)) = owner
                    .backend()
                    .get_chat_turn(&org_id, &session_id, &orphaned_turn_id)
                    .await
                    && turn_rec.status == ChatTurnStatus::Running
                {
                    let _ = self
                        .stop_unowned_turn(&owner, &org_id, &session_id, &orphaned_turn_id, &reason)
                        .await;
                }
            }

            for (cancelled_turn, persisted) in claim_result.interrupted {
                self.publish_session_event(&format_chat_event(persisted));
                if let Ok(Some(session_rec)) =
                    owner.backend().get_chat_session(&org_id, &session_id).await
                {
                    self.publish_org_event(org_event_from_session(
                        &session_rec,
                        "turn_interrupted",
                        Some(cancelled_turn.id),
                        Some(ChatTurnStatus::Interrupted),
                    ));
                }
            }

            let Some((turn, interrupt_flag, interrupt_reason, _active_turn_guard)) =
                claimed_with_interrupt
            else {
                // Release any acquired host slot immediately before re-checking or exiting.
                drop(host_slot_permit.take());
                drop(_claim);
                // Keep the session worker and its wake registration during backoff.
                // Successful host checks must not reset consecutive claim failures.
                if claim_failed
                    && !self
                        .wait_host_slot_db_backoff_with_cancel(
                            &mut claim_retries,
                            None,
                            claim_wait.as_ref().map(|(_, notify)| notify.as_ref()),
                        )
                        .await
                {
                    break;
                }
                drop(claim_wait);
                // Release worker slot and re-check once to prevent missed-wakeup races.
                worker_guard.release();
                let recheck = owner
                    .backend()
                    .list_chat_turns_for_session(&org_id, &session_id)
                    .await;
                let recheck_failed = recheck.is_err();
                let has_more = recheck
                    .map(|turns| turns.iter().any(|t| t.status == ChatTurnStatus::Queued))
                    .unwrap_or(true);
                if has_more {
                    enum RecheckAction {
                        Continue,
                        Break,
                        ScheduleWaiter,
                    }
                    let action = {
                        let mut slots =
                            self.session_slots.lock().unwrap_or_else(|e| e.into_inner());
                        match slots.get(&key) {
                            None => {
                                slots.insert(key.clone(), SessionSlotKind::Draining);
                                worker_guard.released = false;
                                RecheckAction::Continue
                            }
                            Some(SessionSlotKind::Draining) => RecheckAction::Break,
                            Some(SessionSlotKind::ExclusiveNonDraining) => {
                                RecheckAction::ScheduleWaiter
                            }
                        }
                    };
                    match action {
                        RecheckAction::Continue => {
                            if recheck_failed
                                && !self
                                    .wait_host_slot_db_backoff(&mut host_slot_db_retries)
                                    .await
                            {
                                break;
                            }
                            continue;
                        }
                        RecheckAction::Break => break,
                        RecheckAction::ScheduleWaiter => {
                            self.ensure_session_worker_running(
                                owner, auth, ai_service, org_id, org_name, session_id,
                            );
                            break;
                        }
                    }
                }
                break;
            };

            drop(claim_wait);
            // A Stop that arrived during the claim may so far exist only in this process.
            let pending_stop = interrupt_reason
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .map(|interrupt| interrupt.reason().to_string());
            if let Some(reason) = pending_stop
                && let Err(err) = owner
                    .backend()
                    .request_chat_turn_interrupt(&org_id, &session_id, &turn.id, &reason)
                    .await
            {
                // The in-memory request still prevents dispatch and requeue.
                tracing::warn!(turn_id = %turn.id, error = ?err, "failed to persist pending chat interrupt");
            }
            if !interrupt_flag.load(Ordering::SeqCst)
                && self
                    .stop_before_dispatch_on_shutdown(owner.backend().as_ref(), &turn)
                    .await
            {
                break;
            }

            // Keep the claim alive through host reassignment, provider work and approval waits.
            let heartbeat = self.maintain_chat_lease(owner.backend().as_ref(), &turn, claimed_at);
            let execute = self.execute_single_turn(
                &owner,
                &auth,
                &ai_service,
                &org_id,
                &org_name,
                &session_id,
                turn.clone(),
                interrupt_flag.clone(),
                interrupt_reason.clone(),
                host_slot_permit,
            );
            tokio::pin!(execute);
            tokio::select! {
                biased;
                _ = heartbeat => {
                    *interrupt_reason.lock().unwrap_or_else(|e| e.into_inner()) = Some(ChatInterrupt::LeaseLost);
                    interrupt_flag.store(true, Ordering::SeqCst);
                    self.notify_waiting_session(&org_id, &session_id);
                    let active = self.active_turn(&org_id, &session_id, &turn.id);
                    let interrupt = async {
                        if let Some(active) = active
                            && let Err(err) = self
                                .interrupt_provider(&org_id, &session_id, &active, CHAT_LEASE_LOST)
                                .await
                        {
                            tracing::debug!(turn_id = %turn.id, error = %err, "provider did not accept lease loss");
                        }
                    };
                    // Keep polling the provider while its interrupt RPC is in flight.
                    tokio::join!(interrupt, execute);
                    self.finalize_lost_claim(&owner, &turn).await;
                }
                _ = &mut execute => {}
            }
            // `host_slot_permit` was owned by `execute_single_turn` and dropped when it returned,
            // ensuring other agents queued on the same host get fair FIFO access before we loop.
        }
    }

    async fn maintain_chat_lease(
        &self,
        backend: &dyn OwnerBackend,
        turn: &AgentChatTurnRecord,
        claimed_at: tokio::time::Instant,
    ) {
        let (tx, mut rx) = mpsc::channel(1);
        let renew = maintain_turn_lease(
            turn.id.as_str(),
            claimed_at,
            self.lease_duration,
            self.heartbeat_interval,
            || async {
                match backend.renew_chat_turn_lease(turn).await? {
                    ChatLeaseRenewal::Lost => return Ok(false),
                    ChatLeaseRenewal::Renewed => {}
                    ChatLeaseRenewal::InterruptRequested(reason) => {
                        if let Some(active) =
                            self.active_turn(&turn.org_id, &turn.session_id, &turn.id)
                        {
                            if active.request_interrupt(&reason) {
                                self.notify_waiting_session(&turn.org_id, &turn.session_id);
                            }
                            // Repeat on every heartbeat until the provider accepts it. A full
                            // channel means an earlier attempt is still waiting.
                            if !active.interrupt_acknowledged.load(Ordering::SeqCst) {
                                let _ = tx.try_send((active, reason));
                            }
                        }
                    }
                }
                Ok(true)
            },
        );
        // Keep both execution and lease renewal polled during the interrupt RPC.
        tokio::pin!(renew);
        tokio::select! {
            _ = &mut renew => {}
            _ = async {
                while let Some((active, reason)) = rx.recv().await {
                    // An explicit Stop may have been accepted while this attempt waited.
                    if !active.interrupt_acknowledged.load(Ordering::SeqCst)
                        && let Err(err) = self
                            .interrupt_provider(&turn.org_id, &turn.session_id, &active, &reason)
                            .await
                    {
                        tracing::debug!(turn_id = %turn.id, error = %err, "retrying chat interrupt on the next heartbeat");
                    }
                }
            } => renew.await,
        }
    }

    async fn stop_before_dispatch_on_shutdown(
        &self,
        backend: &dyn OwnerBackend,
        turn: &AgentChatTurnRecord,
    ) -> bool {
        if !self.shutting_down.load(Ordering::SeqCst) {
            return false;
        }
        // Only a leased claim originated in the queue. A pre-existing running
        // turn has no safe queue position to restore.
        if turn.leased_until.is_none() {
            self.emit_and_finalize_interrupted_turn(backend, turn, CHAT_SERVER_SHUTDOWN.into())
                .await;
            return true;
        }
        for attempt in 0..3 {
            match backend.requeue_claimed_chat_turn(turn).await {
                Ok(true) => break,
                Ok(false) => {
                    // A durable Stop prevents requeue. A stale generation cannot commit.
                    self.emit_and_finalize_interrupted_turn(
                        backend,
                        turn,
                        CHAT_SERVER_SHUTDOWN.into(),
                    )
                    .await;
                    break;
                }
                Err(err) => {
                    tracing::error!(turn_id = %turn.id, error = ?err, "failed to requeue chat turn during shutdown");
                    if attempt < 2 {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            }
        }
        true
    }

    async fn finalize_turn_safely(
        &self,
        backend: &dyn OwnerBackend,
        claim: &AgentChatTurnRecord,
        mut input: CompleteChatTurnInput,
        mut effects: ChatTurnEffects,
    ) {
        // Pre-existing running turns have no queue claim. Never drop a worker's
        // generation on a retry or on the failure fallback.
        let generation = claim.leased_until.map(|_| claim.claim_generation);
        let mut retries = 0;
        let mut stripped = false;
        let ((session, turn, _, event), preceding) = loop {
            match backend
                .complete_chat_turn_with_effects(&input, false, generation, &effects)
                .await
            {
                Ok(committed) => break committed,
                Err(OwnerError::Conflict(
                    super::backend::CHAT_TURN_FINALIZED | super::backend::CHAT_CLAIM_LOST,
                )) => return,
                // Only a rejected payload can never commit. Replace it with a bare failure.
                Err(err @ OwnerError::BadRequest(_)) if !stripped => {
                    tracing::error!(turn_id = %input.turn_id, error = ?err, "chat turn commit rejected");
                    stripped = true;
                    effects = ChatTurnEffects::default();
                    input = CompleteChatTurnInput {
                        status: ChatTurnStatus::Failed,
                        agent_message: None,
                        checkpoint_ref: None,
                        error_summary: Some("Turn finalization failed".to_string()),
                        mark_needs_attention: true,
                        ..input
                    };
                }
                // Any other error says nothing about the reply. Never overwrite a valid reply
                // and checkpoint with a failure because storage was unhealthy.
                Err(err) => {
                    if retries == 3 {
                        tracing::warn!(turn_id = %input.turn_id, error = ?err, "chat completion unavailable; leaving claim for recovery");
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(50 << retries)).await;
                    retries += 1;
                }
            }
        };
        for event in preceding {
            self.publish_session_event(&format_chat_event(event));
        }
        self.publish_committed_turn(session, &turn, event);
    }

    fn publish_committed_turn(
        &self,
        session: AgentChatSessionRecord,
        turn: &AgentChatTurnRecord,
        event: AgentChatEventRecord,
    ) {
        let event = format_chat_event(event);
        self.publish_session_event(&event);
        self.publish_org_event(org_event_from_session(
            &session,
            &event.event_type,
            Some(turn.id.clone()),
            Some(turn.status),
        ));
    }

    async fn load_agent_after_host_slot_wait(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<dispatch_core::Agent>, OwnerError> {
        #[cfg(test)]
        {
            let mut rem = self
                .test_fail_post_acquire_get_agent_remaining
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if *rem > 0 {
                *rem -= 1;
                return Err(OwnerError::Internal);
            }
        }
        backend.get_agent(org_id, agent_id).await
    }

    async fn emit_and_finalize_interrupted_turn(
        &self,
        backend: &dyn OwnerBackend,
        turn: &AgentChatTurnRecord,
        reason: String,
    ) {
        self.finalize_turn_safely(
            backend,
            turn,
            CompleteChatTurnInput {
                org_id: turn.org_id.clone(),
                session_id: turn.session_id.clone(),
                turn_id: turn.id.clone(),
                status: ChatTurnStatus::Interrupted,
                agent_message: None,
                checkpoint_ref: None,
                error_summary: Some(reason),
                mark_needs_attention: false,
            },
            ChatTurnEffects::default(),
        )
        .await;
    }

    async fn emit_and_finalize_failed_turn(
        &self,
        backend: &dyn OwnerBackend,
        turn: &AgentChatTurnRecord,
        error: String,
    ) {
        self.finalize_turn_safely(
            backend,
            turn,
            CompleteChatTurnInput {
                org_id: turn.org_id.clone(),
                session_id: turn.session_id.clone(),
                turn_id: turn.id.clone(),
                status: ChatTurnStatus::Failed,
                agent_message: None,
                checkpoint_ref: None,
                error_summary: Some(error),
                mark_needs_attention: true,
            },
            ChatTurnEffects::default(),
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_single_turn(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        org_id: &OrgId,
        org_name: &str,
        session_id: &ChatSessionId,
        turn: AgentChatTurnRecord,
        interrupt_flag: Arc<AtomicBool>,
        interrupt_reason: Arc<StdMutex<Option<ChatInterrupt>>>,
        mut host_slot_permit: Option<HostSlotPermit>,
    ) {
        let backend = owner.backend();
        let lease_lost = || {
            matches!(
                *interrupt_reason.lock().unwrap_or_else(|e| e.into_inner()),
                Some(ChatInterrupt::LeaseLost)
            )
        };
        let current_interrupt_reason = || {
            interrupt_reason
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .map(ChatInterrupt::reason)
                .unwrap_or("Interrupted by owner")
                .to_string()
        };
        // A storage error is never equivalent to an empty prompt, policy, or provider state.
        macro_rules! read_turn {
            ($read:expr, $what:literal) => {
                match $read.await {
                    Ok(value) => value,
                    Err(err) => {
                        if lease_lost() {
                            return;
                        }
                        tracing::warn!(turn_id = %turn.id, error = ?err, "failed to load {}", $what);
                        self.emit_and_finalize_failed_turn(backend.as_ref(), &turn,
                            concat!("Storage error loading ", $what).into()).await;
                        return;
                    }
                }
            };
        }
        let Some(mut session) =
            read_turn!(backend.get_chat_session(org_id, session_id), "chat session")
        else {
            self.emit_and_finalize_failed_turn(
                backend.as_ref(),
                &turn,
                "Chat session unavailable during turn execution".into(),
            )
            .await;
            return;
        };
        let Some(mut agent) = read_turn!(
            backend.get_agent(org_id, &session.agent_id),
            "assigned agent"
        ) else {
            self.emit_and_finalize_failed_turn(
                backend.as_ref(),
                &turn,
                "Assigned agent unavailable during turn execution".into(),
            )
            .await;
            return;
        };

        let key = (org_id.clone(), session_id.clone());

        // Close host-reassignment TOCTOU between initial slot acquisition and turn execution:
        // verify our held `HostSlotPermit` matches the agent's current effective host; if the
        // agent moved to a different host (or no permit was held), release the old permit first
        // and acquire a verified permit on the current host before running the turn.
        if let Some(ref hosts) = self.hosts {
            const REACQUIRE_DB_RETRY_LIMIT: u32 = 5;
            let mut reacquire_db_retries: u32 = 0;
            loop {
                // Check interrupt / shutdown BEFORE the permit-match `break` so an interrupt or
                // shutdown racing with an uncontended `Acquired` permit never starts a turn.
                if !interrupt_flag.load(Ordering::SeqCst)
                    && self
                        .stop_before_dispatch_on_shutdown(backend.as_ref(), &turn)
                        .await
                {
                    return;
                }
                if interrupt_flag.load(Ordering::SeqCst) {
                    drop(host_slot_permit.take());
                    if lease_lost() {
                        return;
                    }
                    let reason = current_interrupt_reason();
                    self.emit_and_finalize_interrupted_turn(backend.as_ref(), &turn, reason)
                        .await;
                    return;
                }

                let effective_host = effective_agent_host_id(&agent);
                if host_slot_permit.as_ref().map(HostSlotPermit::host_id) == Some(&effective_host) {
                    break;
                }
                drop(host_slot_permit.take());

                let (_wait_guard, wait_notify) = self.register_session_wait(&key, agent.id());

                if interrupt_flag.load(Ordering::SeqCst)
                    || self.shutting_down.load(Ordering::SeqCst)
                {
                    continue;
                }

                // Re-read session & agent AFTER registering `wait_notify` so a concurrent archive,
                // disable, or host reassignment cannot slip in before `scheduler.acquire`.
                let refreshed_session = match backend.get_chat_session(org_id, session_id).await {
                    Ok(Some(s)) => s,
                    Ok(None) => {
                        self.emit_and_finalize_failed_turn(
                            backend.as_ref(),
                            &turn,
                            "Chat session unavailable while waiting for host slot".to_string(),
                        )
                        .await;
                        return;
                    }
                    Err(err) => {
                        tracing::warn!(
                            org_id = %org_id,
                            session_id = %session_id,
                            error = ?err,
                            "transient DB error reading chat session before host-slot re-acquisition"
                        );
                        if interrupt_flag.load(Ordering::SeqCst)
                            || self.shutting_down.load(Ordering::SeqCst)
                        {
                            continue;
                        }
                        if reacquire_db_retries >= REACQUIRE_DB_RETRY_LIMIT {
                            self.emit_and_finalize_failed_turn(
                                backend.as_ref(),
                                &turn,
                                "Unable to verify chat session while waiting for host slot"
                                    .to_string(),
                            )
                            .await;
                            return;
                        }
                        let _ = self
                            .wait_host_slot_db_backoff_with_cancel(
                                &mut reacquire_db_retries,
                                Some(&interrupt_flag),
                                Some(&wait_notify),
                            )
                            .await;
                        continue;
                    }
                };
                let refreshed_agent = match backend
                    .get_agent(org_id, &refreshed_session.agent_id)
                    .await
                {
                    Ok(Some(a)) => a,
                    Ok(None) => {
                        self.emit_and_finalize_failed_turn(
                            backend.as_ref(),
                            &turn,
                            "Assigned agent unavailable while waiting for host slot".to_string(),
                        )
                        .await;
                        return;
                    }
                    Err(err) => {
                        tracing::warn!(
                            org_id = %org_id,
                            session_id = %session_id,
                            error = ?err,
                            "transient DB error reading assigned agent before host-slot re-acquisition"
                        );
                        if interrupt_flag.load(Ordering::SeqCst)
                            || self.shutting_down.load(Ordering::SeqCst)
                        {
                            continue;
                        }
                        if reacquire_db_retries >= REACQUIRE_DB_RETRY_LIMIT {
                            self.emit_and_finalize_failed_turn(
                                backend.as_ref(),
                                &turn,
                                "Unable to verify assigned agent while waiting for host slot"
                                    .to_string(),
                            )
                            .await;
                            return;
                        }
                        let _ = self
                            .wait_host_slot_db_backoff_with_cancel(
                                &mut reacquire_db_retries,
                                Some(&interrupt_flag),
                                Some(&wait_notify),
                            )
                            .await;
                        continue;
                    }
                };
                session = refreshed_session;
                agent = refreshed_agent;
                if session.status.is_archived() {
                    self.emit_and_finalize_interrupted_turn(
                        backend.as_ref(),
                        &turn,
                        "Chat session was archived while waiting for host slot".to_string(),
                    )
                    .await;
                    return;
                }
                if agent.status() == AgentStatus::Disabled {
                    self.emit_and_finalize_interrupted_turn(
                        backend.as_ref(),
                        &turn,
                        "Assigned agent was disabled while waiting for host slot".to_string(),
                    )
                    .await;
                    return;
                }
                if effective_agent_host_id(&agent) != effective_host {
                    reacquire_db_retries = 0;
                    continue;
                }

                let db_limit = match hosts.execution_limit(owner, org_id, &effective_host).await {
                    Ok(limit) => limit,
                    Err(err) => {
                        tracing::warn!(
                            org_id = %org_id,
                            host_id = %effective_host,
                            error = ?err,
                            "transient DB error reading host concurrency limit during host-reassignment permit re-acquisition"
                        );
                        if interrupt_flag.load(Ordering::SeqCst)
                            || self.shutting_down.load(Ordering::SeqCst)
                        {
                            continue;
                        }
                        if reacquire_db_retries >= REACQUIRE_DB_RETRY_LIMIT {
                            self.emit_and_finalize_failed_turn(
                                backend.as_ref(),
                                &turn,
                                "Unable to verify host concurrency limit for assigned host"
                                    .to_string(),
                            )
                            .await;
                            return;
                        }
                        let _ = self
                            .wait_host_slot_db_backoff_with_cancel(
                                &mut reacquire_db_retries,
                                Some(&interrupt_flag),
                                Some(&wait_notify),
                            )
                            .await;
                        continue;
                    }
                };

                match hosts
                    .scheduler()
                    .acquire(
                        org_id.clone(),
                        effective_host,
                        db_limit,
                        Arc::clone(&wait_notify),
                    )
                    .await
                {
                    HostSlotAcquireOutcome::Acquired(new_permit) => {
                        host_slot_permit = Some(new_permit);
                    }
                    HostSlotAcquireOutcome::Interrupted => {
                        if interrupt_flag.load(Ordering::SeqCst)
                            || self.shutting_down.load(Ordering::SeqCst)
                        {
                            continue;
                        }
                    }
                }

                // Fail-closed refresh of both session & agent after `acquire` returns (on BOTH
                // `Acquired` and `Interrupted`), distinguishing `Ok(None)` from transient `Err`.
                let refreshed_session = match backend.get_chat_session(org_id, session_id).await {
                    Ok(Some(s)) => s,
                    Ok(None) => {
                        drop(host_slot_permit.take());
                        self.emit_and_finalize_failed_turn(
                            backend.as_ref(),
                            &turn,
                            "Chat session unavailable after host slot wait".to_string(),
                        )
                        .await;
                        return;
                    }
                    Err(err) => {
                        tracing::warn!(
                            org_id = %org_id,
                            session_id = %session_id,
                            error = ?err,
                            "transient DB error reading chat session after host-slot wait"
                        );
                        drop(host_slot_permit.take());
                        if interrupt_flag.load(Ordering::SeqCst)
                            || self.shutting_down.load(Ordering::SeqCst)
                        {
                            continue;
                        }
                        if reacquire_db_retries >= REACQUIRE_DB_RETRY_LIMIT {
                            self.emit_and_finalize_failed_turn(
                                backend.as_ref(),
                                &turn,
                                "Unable to verify chat session after host slot wait".to_string(),
                            )
                            .await;
                            return;
                        }
                        let _ = self
                            .wait_host_slot_db_backoff_with_cancel(
                                &mut reacquire_db_retries,
                                Some(&interrupt_flag),
                                Some(&wait_notify),
                            )
                            .await;
                        continue;
                    }
                };
                let refreshed_agent = match self
                    .load_agent_after_host_slot_wait(
                        backend.as_ref(),
                        org_id,
                        &refreshed_session.agent_id,
                    )
                    .await
                {
                    Ok(Some(a)) => a,
                    Ok(None) => {
                        drop(host_slot_permit.take());
                        self.emit_and_finalize_failed_turn(
                            backend.as_ref(),
                            &turn,
                            "Assigned agent unavailable after host slot wait".to_string(),
                        )
                        .await;
                        return;
                    }
                    Err(err) => {
                        tracing::warn!(
                            org_id = %org_id,
                            session_id = %session_id,
                            error = ?err,
                            "transient DB error reading assigned agent after host-slot wait"
                        );
                        drop(host_slot_permit.take());
                        if interrupt_flag.load(Ordering::SeqCst)
                            || self.shutting_down.load(Ordering::SeqCst)
                        {
                            continue;
                        }
                        if reacquire_db_retries >= REACQUIRE_DB_RETRY_LIMIT {
                            self.emit_and_finalize_failed_turn(
                                backend.as_ref(),
                                &turn,
                                "Unable to verify assigned agent after host slot wait".to_string(),
                            )
                            .await;
                            return;
                        }
                        let _ = self
                            .wait_host_slot_db_backoff_with_cancel(
                                &mut reacquire_db_retries,
                                Some(&interrupt_flag),
                                Some(&wait_notify),
                            )
                            .await;
                        continue;
                    }
                };
                reacquire_db_retries = 0;
                session = refreshed_session;
                agent = refreshed_agent;
                if session.status.is_archived() {
                    drop(host_slot_permit.take());
                    self.emit_and_finalize_interrupted_turn(
                        backend.as_ref(),
                        &turn,
                        "Chat session was archived while waiting for host slot".to_string(),
                    )
                    .await;
                    return;
                }
                if agent.status() == AgentStatus::Disabled {
                    drop(host_slot_permit.take());
                    self.emit_and_finalize_interrupted_turn(
                        backend.as_ref(),
                        &turn,
                        "Assigned agent was disabled while waiting for host slot".to_string(),
                    )
                    .await;
                    return;
                }
            }
        }
        let _held_host_slot_permit = host_slot_permit;

        let agent_meta = read_turn!(
            backend.list_agent_metadata_for_org(org_id),
            "agent metadata"
        )
        .remove(agent.id());

        let runtime_kind = agent.runtime();
        {
            let mut st = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ctrl) = st.turns.get_mut(&key)
                && ctrl.turn_id == turn.id
            {
                ctrl.runtime_kind = Some(runtime_kind);
            }
        }

        self.publish_org_event(org_event_from_session(
            &session,
            "turn_running",
            Some(turn.id.clone()),
            Some(ChatTurnStatus::Running),
        ));

        // Load product policy + project scope + auto-merge repos for monotonic autonomy attenuation.
        let (policy, auto_merge_repos) = if let Some(ref pid) = session.product_id {
            let pol = read_turn!(backend.get_product_policy(org_id, pid), "product policy");
            let auto_merge = read_turn!(
                backend.list_product_auto_merge_repos(org_id),
                "auto-merge repositories"
            )
            .remove(pid)
            .unwrap_or_default();
            (pol, auto_merge)
        } else {
            (None, Vec::new())
        };
        let project_scope = if let Some(ref proj_id) = session.project_id {
            read_turn!(backend.list_project_scopes_for_org(org_id), "project scope").remove(proj_id)
        } else {
            None
        };
        let parsed_repo = session
            .repository
            .as_deref()
            .and_then(|r| RepoIdentifier::parse(r).ok());
        // Re-verify `session.repository` is STILL permitted by both product policy and project
        // scope (if configured) before provisioning or exposing an isolated worktree.
        let repo_still_allowed = match (&session.product_id, &parsed_repo) {
            (Some(_), Some(repo)) => {
                let prod_ok = policy
                    .as_ref()
                    .is_some_and(|p| p.scope.repositories().contains(repo));
                let proj_ok = project_scope
                    .as_ref()
                    .is_none_or(|ps| ps.scope().repositories().contains(repo));
                prod_ok && proj_ok
            }
            _ => false,
        };
        let mut effective = compute_effective_chat_autonomy(
            agent.chat_autonomy_mode(),
            session
                .autonomy_override
                .map(|ov| dispatch_core::clamp_autonomy_for_runtime(agent.runtime(), ov)),
            policy.as_ref(),
            &auto_merge_repos,
            parsed_repo.as_ref(),
        );
        effective.effective_mode =
            dispatch_core::clamp_autonomy_for_runtime(agent.runtime(), effective.effective_mode);
        let is_remote_host = !crate::hosts::effective_agent_host_id(&agent).is_local();
        let allow_worktree = !is_remote_host
            && repo_still_allowed
            && effective.effective_mode != ChatAutonomyMode::PlanReadOnly;

        // Remote linked hosts must NEVER receive or mutate control-plane filesystem paths.
        // Fail closed cleanly if a repo-bound session targets a linked remote host.
        let remote_worktree_unsupported_error: Option<String> = if is_remote_host
            && (parsed_repo.is_some() || session.worktree_path.is_some())
        {
            Some(
                    "Repository-bound git worktree sessions on linked remote hosts are not yet supported; use a workspace chat session or a Local Host agent."
                        .to_string(),
                )
        } else {
            None
        };

        // Database writes after execution are fenced by completion itself. Confirm
        // immediately before external mutations and dispatch, including retries.
        // A Stop ends the wait unless `allow_stopped`, which requires a storage answer
        // because a stopped turn still owns its worktree until it loses the lease.
        let confirm_claim = async |allow_stopped: bool| {
            if turn.leased_until.is_none() {
                return true;
            }
            // The outer heartbeat enforces the remaining claim deadline and signals
            // lease loss through this same notifier, even during a stalled RPC.
            let (_guard, wake) = self.register_session_wait(&key, agent.id());
            let shutdown = self.shutdown_notify.notified();
            tokio::pin!(shutdown);
            shutdown.as_mut().enable();
            let deadline = tokio::time::Instant::now() + self.lease_duration;
            let mut delay = Duration::ZERO;
            let halted = || {
                if allow_stopped {
                    lease_lost()
                } else {
                    interrupt_flag.load(Ordering::SeqCst)
                }
            };
            while !halted() && !self.shutting_down.load(Ordering::SeqCst) {
                let renewed = tokio::select! {
                    biased;
                    _ = &mut shutdown => break,
                    _ = wake.notified() => continue,
                    _ = tokio::time::sleep_until(deadline) => Ok(ChatLeaseRenewal::Lost),
                    result = async {
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                        backend.renew_chat_turn_lease(&turn).await
                    } => result,
                };
                match renewed {
                    Ok(ChatLeaseRenewal::Renewed) => break,
                    Ok(ChatLeaseRenewal::InterruptRequested(reason)) => {
                        interrupt_reason
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .get_or_insert(ChatInterrupt::Owner(reason));
                        interrupt_flag.store(true, Ordering::SeqCst);
                        break;
                    }
                    Ok(ChatLeaseRenewal::Lost) => {
                        *interrupt_reason.lock().unwrap_or_else(|e| e.into_inner()) =
                            Some(ChatInterrupt::LeaseLost);
                        interrupt_flag.store(true, Ordering::SeqCst);
                        self.finalize_lost_claim(owner, &turn).await;
                        return false;
                    }
                    Err(err) => {
                        tracing::warn!(turn_id = %turn.id, error = ?err, "failed to confirm chat turn lease");
                        delay =
                            (delay * 2).clamp(Duration::from_millis(100), Duration::from_secs(2));
                    }
                }
            }
            !lease_lost()
        };

        let can_mutate_worktree = async |allow_stopped: bool| {
            confirm_claim(allow_stopped).await
                && (allow_stopped || !interrupt_flag.load(Ordering::SeqCst))
                && !self.shutting_down.load(Ordering::SeqCst)
        };

        // Lazily provision isolated worktree ONLY for policy-allowed repo-bound non-read-only
        // Local Host sessions.
        if allow_worktree
            && !interrupt_flag.load(Ordering::SeqCst)
            && let Some(ref repo) = parsed_repo
            && session.worktree_path.is_none()
            && self.worktrees.is_configured()
            && can_mutate_worktree(false).await
        {
            let base_ref = session.base_ref.as_deref().unwrap_or("main");
            match self
                .worktrees
                .ensure_worktree(session_id, repo, base_ref)
                .await
            {
                Ok(wt_path) => {
                    if let Some(path_str) = wt_path.to_str()
                        && backend
                            .set_chat_session_worktree_path(org_id, session_id, path_str)
                            .await
                            .is_ok()
                    {
                        session.worktree_path = Some(path_str.to_string());
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        session_id = %session_id,
                        error = %err,
                        "failed to lazily provision isolated chat worktree"
                    );
                }
            }
        }
        let effective_working_dir = if allow_worktree {
            session.worktree_path.clone()
        } else {
            None
        };

        // Load owner prompt text & bounded conversation history.
        let all_messages = read_turn!(
            backend.list_chat_messages_for_session(org_id, session_id),
            "owner prompt"
        );
        let Some(owner_msg) = turn.owner_message_id.as_ref().and_then(|id| {
            all_messages
                .iter()
                .find(|m| &m.id == id && m.role == ChatMessageRole::Owner)
        }) else {
            self.emit_and_finalize_failed_turn(
                backend.as_ref(),
                &turn,
                "Owner prompt missing from storage".into(),
            )
            .await;
            return;
        };
        let turns = read_turn!(
            backend.list_chat_turns_for_session(org_id, session_id),
            "chat turn history"
        );
        let prompt_text = owner_msg.content.clone();

        let latest_compaction = read_turn!(
            backend.list_chat_telemetry_events(org_id, session_id),
            "chat compaction history"
        )
        .into_iter()
        .rev()
        .find(|e| e.event_type == "context_compacted");
        let compacted_through_seq = latest_compaction.as_ref().and_then(|ev| {
            ev.payload_json
                .get("compacted_through_message_seq")
                .and_then(Value::as_i64)
        });
        let compacted_summary = latest_compaction.as_ref().and_then(|ev| {
            ev.payload_json
                .get("summary")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });
        let compacted_at_ts = latest_compaction.as_ref().map(|ev| ev.created_at);
        let latest_compaction_preserves_handle = latest_compaction.as_ref().is_some_and(|ev| {
            ev.payload_json
                .get("preserve_runtime_handle")
                .and_then(Value::as_bool)
                == Some(true)
        });

        let mut history: Vec<(String, String)> = Vec::new();
        if let Some(summary_text) = compacted_summary {
            let (safe_summary, _) = ai_service.redact_text(&summary_text);
            history.push((
                "system".to_string(),
                truncate_utf8_bytes(&safe_summary, 2400),
            ));
        } else if let Some(boundary_seq) = compacted_through_seq {
            history.push((
                "system".to_string(),
                format!(
                    "Conversation context through message #{boundary_seq} was compacted. Continue cleanly from the most recent messages below."
                ),
            ));
        } else if compacted_at_ts.is_some() {
            history.push((
                "system".to_string(),
                "Earlier conversation context was compacted. Continue cleanly from the most recent messages below."
                    .to_string(),
            ));
        }
        history.extend(recent_chat_history(
            &all_messages,
            &turns,
            turn.turn_seq,
            compacted_through_seq,
            compacted_at_ts,
            ai_service,
        ));

        let (persona, grounded_context) = read_turn!(
            OwnerService::build_agent_chat_grounding(
                backend.as_ref(),
                ai_service,
                org_id,
                org_name,
                &session,
            ),
            "chat grounding"
        );

        // Enforce organization runtime model allowlist before dispatching a turn so a policy
        // tightened after an agent was configured cannot be bypassed by an existing model pin or
        // an unpinned harness default.
        let configured_model = agent_meta
            .as_ref()
            .and_then(|m| m.model.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let model_policy_error = match backend
            .get_org_runtime_model_policy(org_id, runtime_kind)
            .await
        {
            Ok(Some(policy)) if !policy.allowed_models.is_empty() => match configured_model {
                None => Some(format!(
                    "Organization model policy requires an explicitly allowlisted model for {}; select a model in Agent Settings.",
                    crate::db::runtime_kind_to_str(runtime_kind)
                )),
                Some(m) if !crate::hosts::model_allowed_by_policy(m, &policy.allowed_models) => {
                    Some(format!(
                        "Model `{m}` is not permitted by the organization model policy for this runtime. Update the agent's model in Agent Settings."
                    ))
                }
                Some(_) => None,
            },
            Ok(_) => None,
            Err(_) => Some(
                "Unable to verify organization model policy before running this turn.".to_string(),
            ),
        };

        // Provision scoped short-lived MCP worker token ONLY when the live provider supports MCP
        // AND effective autonomy is not `plan_read_only` (never mint write-capable worker tokens
        // for read-only planning sessions).
        let (live_provider, auth_required_error) = if model_policy_error.is_some() {
            (None, None)
        } else if let Some(ref hosts) = self.hosts {
            match hosts
                .resolve_harness_provider_for_agent(owner, org_id, &agent)
                .await
            {
                crate::hosts::ResolvedAgentHarness::Resolved(p) => (Some(p), None),
                crate::hosts::ResolvedAgentHarness::AuthRequired(msg) => (None, Some(msg)),
                crate::hosts::ResolvedAgentHarness::LegacyFallback => {
                    (self.configured_provider_for_org(org_id, runtime_kind), None)
                }
            }
        } else {
            (self.configured_provider_for_org(org_id, runtime_kind), None)
        };
        {
            let mut st = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ctrl) = st.turns.get_mut(&key)
                && ctrl.turn_id == turn.id
            {
                ctrl.provider = live_provider.clone();
            }
        }
        let mut mcp_token_guard: Option<McpTokenRevokeGuard> = None;
        let mut mcp_worker_token_id: Option<CredentialId> = None;
        let mcp_bridge = if !interrupt_flag.load(Ordering::SeqCst)
            && effective.effective_mode != ChatAutonomyMode::PlanReadOnly
            && let Some(ref provider) = live_provider
            && provider.capabilities().supports_mcp
        {
            let label = format!("chat:{}:{}", session_id.as_str(), turn.turn_seq);
            match auth
                .issue_chat_turn_worker_token(
                    org_id.clone(),
                    agent.id().clone(),
                    session_id.clone(),
                    turn.id.clone(),
                    Some(label),
                    Some(EPHEMERAL_CHAT_MCP_TOKEN_TTL_SECS),
                )
                .await
            {
                Ok(issued) => {
                    let issued_token_id = issued.record.token_id.clone();
                    let mut guard = McpTokenRevokeGuard::new(auth.clone(), issued_token_id.clone());
                    // Pass bare server base URL WITHOUT `/api/v1/worker` because `dispatch-mcp`
                    // appends `/api/v1/worker/...` internally.
                    let endpoint = owner.public_url().trim_end_matches('/').to_string();
                    let mut bridge = McpBridgeConfig::new(
                        endpoint,
                        RuntimeSecret::new(issued.bearer_token.expose().to_string()),
                    );
                    let mut extra = BTreeMap::new();
                    extra.insert(
                        "DISPATCH_CHAT_SESSION_ID".to_string(),
                        session_id.as_str().to_string(),
                    );
                    extra.insert(
                        "DISPATCH_CHAT_TURN_ID".to_string(),
                        turn.id.as_str().to_string(),
                    );
                    extra.insert(
                        "DISPATCH_CHAT_AUTONOMY_MODE".to_string(),
                        effective.effective_mode.as_str().to_string(),
                    );
                    extra.insert(
                        "DISPATCH_CHAT_SCOPE_KIND".to_string(),
                        session.scope_kind.as_str().to_string(),
                    );
                    if let Some(ref pid) = session.product_id {
                        extra.insert("DISPATCH_PRODUCT_ID".to_string(), pid.as_str().to_string());
                    }
                    if let Some(ref proj_id) = session.project_id {
                        extra.insert(
                            "DISPATCH_PROJECT_ID".to_string(),
                            proj_id.as_str().to_string(),
                        );
                    }
                    if let Some(ref tid) = session.ticket_id {
                        extra.insert("DISPATCH_TICKET_ID".to_string(), tid.as_str().to_string());
                    }
                    if let Some(ref repo) = session.repository {
                        extra.insert("DISPATCH_REPOSITORY".to_string(), repo.clone());
                    }
                    bridge.extra_env = extra;
                    if bridge.validate().is_ok() {
                        mcp_token_guard = Some(guard);
                        mcp_worker_token_id = Some(issued_token_id);
                        Some(bridge)
                    } else {
                        guard.revoke_now().await;
                        None
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        session_id = %session_id,
                        error = ?err,
                        "failed to issue ephemeral scoped MCP chat token"
                    );
                    None
                }
            }
        } else {
            None
        };

        let mut effects = ChatTurnEffects::default();
        let existing_handle = match read_turn!(
            backend.get_chat_runtime_handle(org_id, session_id),
            "runtime handle"
        ) {
            Some(h) if h.runtime_kind == runtime_kind => {
                let stale_pre_compaction = !latest_compaction_preserves_handle
                    && compacted_at_ts.is_some_and(|ts| h.updated_at <= ts);
                if stale_pre_compaction {
                    effects.runtime_handle = ChatHandleUpdate::Delete;
                    None
                } else {
                    Some(h.handle_json)
                }
            }
            _ => None,
        };

        if !confirm_claim(false).await {
            return;
        }
        if !interrupt_flag.load(Ordering::SeqCst)
            && self
                .stop_before_dispatch_on_shutdown(backend.as_ref(), &turn)
                .await
        {
            return;
        }

        let mut provider_ran = false;
        // Execute either the configured live HarnessProvider or fall back cleanly to WorkspaceAiService.
        let (
            final_turn_status,
            reply_status,
            final_reply_text,
            raw_final_model,
            raw_error_summary,
            mark_attention,
        ) = if interrupt_flag.load(Ordering::SeqCst) {
            (
                ChatTurnStatus::Interrupted,
                ChatMessageStatus::Completed,
                None,
                None,
                Some(current_interrupt_reason()),
                false,
            )
        } else if let Some(remote_wt_err) = remote_worktree_unsupported_error {
            (
                ChatTurnStatus::Failed,
                ChatMessageStatus::Unavailable,
                Some(remote_wt_err.clone()),
                None,
                Some(remote_wt_err),
                true,
            )
        } else if let Some(policy_err) = model_policy_error {
            (
                ChatTurnStatus::Failed,
                ChatMessageStatus::Unavailable,
                Some(policy_err.clone()),
                None,
                Some(policy_err),
                true,
            )
        } else if let Some(auth_err) = auth_required_error {
            (
                ChatTurnStatus::Failed,
                ChatMessageStatus::Unavailable,
                Some(auth_err.clone()),
                None,
                Some(auth_err),
                true,
            )
        } else if let Some(provider) = live_provider {
            let mut current_handle = existing_handle;
            let mut attempt = 0u8;
            loop {
                if interrupt_flag.load(Ordering::SeqCst) {
                    break (
                        ChatTurnStatus::Interrupted,
                        ChatMessageStatus::Completed,
                        None,
                        None,
                        Some(current_interrupt_reason()),
                        false,
                    );
                }
                attempt += 1;
                let (ev_tx, mut ev_rx) = mpsc::channel::<ChatTurnEvent>(64);
                let partial_acc = Arc::new(StdMutex::new(String::new()));
                let consumer_partial = Arc::clone(&partial_acc);
                let consumer_engine = self.clone();
                let consumer_backend = Arc::clone(backend);
                let consumer_ai = ai_service.clone();
                let consumer_org = org_id.clone();
                let consumer_session = session.clone();
                let consumer_turn_id = turn.id.clone();

                let consumer_handle = tokio::spawn(async move {
                    while let Some(raw_ev) = ev_rx.recv().await {
                        // Only the committed provider result can terminate the turn.
                        if matches!(
                            raw_ev,
                            ChatTurnEvent::TurnCompleted { .. }
                                | ChatTurnEvent::TurnInterrupted { .. }
                                | ChatTurnEvent::TurnFailed { .. }
                        ) {
                            continue;
                        }
                        let (mut safe_ev, mut needs_attn) =
                            sanitize_chat_event(&consumer_ai, raw_ev);
                        if let ChatTurnEvent::DeltaText { ref delta } = safe_ev {
                            let mut buf =
                                consumer_partial.lock().unwrap_or_else(|e| e.into_inner());
                            buf.push_str(delta);
                        }

                        // Persist linked DecisionCard when provider requests owner approval.
                        // Fail closed rather than emitting an unresolvable cardless approval event.
                        if let ChatTurnEvent::ApprovalRequested {
                            ref mut decision_card_id,
                            action,
                            ref summary,
                            ref repository,
                        } = safe_ev
                            && decision_card_id.is_none()
                        {
                            let persisted_card = persist_chat_approval_card(
                                consumer_backend.as_ref(),
                                &consumer_org,
                                &consumer_session,
                                &consumer_turn_id,
                                action,
                                summary,
                                repository.as_deref(),
                            )
                            .await;
                            if let Some(cid) = persisted_card {
                                *decision_card_id = Some(cid);
                            } else {
                                // Emit a non-terminal ApprovalResolved (declined) event instead of
                                // a mid-turn TurnFailed so live streams preserve the single
                                // terminal event invariant per turn.
                                safe_ev = ChatTurnEvent::ApprovalResolved {
                                    decision_card_id: None,
                                    approved: false,
                                    resolution: "declined".to_string(),
                                    reason: Some(
                                        "approval request blocked: missing required product or policy target context"
                                            .to_string(),
                                    ),
                                };
                                needs_attn = true;
                            }
                        }

                        if let Ok(persisted) = consumer_backend
                            .append_chat_event(&AppendChatEventInput {
                                org_id: consumer_org.clone(),
                                session_id: consumer_session.id.clone(),
                                turn_id: Some(consumer_turn_id.clone()),
                                event_type: safe_ev.kind().as_str().to_string(),
                                payload_json: safe_ev.to_payload_json(),
                                mark_needs_attention: needs_attn,
                            })
                            .await
                        {
                            let item = format_chat_event(persisted);
                            consumer_engine.publish_session_event(&item);
                            if needs_attn
                                && let Ok(Some(s)) = consumer_backend
                                    .get_chat_session(&consumer_org, &consumer_session.id)
                                    .await
                            {
                                consumer_engine.publish_org_event(org_event_from_session(
                                    &s,
                                    safe_ev.kind().as_str(),
                                    Some(consumer_turn_id.clone()),
                                    Some(ChatTurnStatus::Running),
                                ));
                            }
                        }
                    }
                });

                let approval_bridge: Arc<dyn ChatApprovalBridge> =
                    Arc::new(EngineChatApprovalBridge {
                        engine: self.clone(),
                        backend: Arc::clone(backend),
                        auth: auth.clone(),
                        ai_service: ai_service.clone(),
                        org_id: org_id.clone(),
                        session: session.clone(),
                        turn_id: turn.id.clone(),
                        worker_token_id: mcp_worker_token_id.clone(),
                        token_renew_interval: CHAT_APPROVAL_TOKEN_RENEW_INTERVAL,
                    });

                let provider_req = ChatProviderTurnRequest {
                    org_id: org_id.clone(),
                    session_id: session_id.clone(),
                    turn_id: turn.id.clone(),
                    turn_seq: turn.turn_seq,
                    agent_id: agent.id().clone(),
                    agent_name: agent.name().to_string(),
                    agent_role: agent.role().to_string(),
                    model: agent_meta.as_ref().and_then(|m| m.model.clone()),
                    profile: agent_meta.as_ref().and_then(|m| m.profile.clone()),
                    prompt: prompt_text.clone(),
                    workspace_context: grounded_context.clone(),
                    history: history.clone(),
                    effective_autonomy: effective.effective_mode,
                    working_directory: effective_working_dir.clone(),
                    repository: session.repository.clone(),
                    base_ref: session.base_ref.clone(),
                    existing_handle: current_handle.clone(),
                    mcp_bridge: mcp_bridge.clone(),
                    timeout: self.turn_timeout,
                    approval_bridge: Some(approval_bridge),
                    approval_timeout: self.approval_timeout,
                };

                provider_ran = true;
                let run_res = provider.run_turn(provider_req, ev_tx).await;
                let _ = consumer_handle.await;

                if lease_lost() {
                    return;
                }
                match run_res {
                    Err(ChatProviderError::HandleExpired { .. })
                        if current_handle.is_some() && attempt == 1 =>
                    {
                        if !confirm_claim(false).await {
                            return;
                        }
                        effects.runtime_handle = ChatHandleUpdate::Delete;
                        current_handle = None;
                        // Shutdown ends the confirmation early, so the lease may be unverified.
                        // A Stop keeps its own reason at the top of the loop.
                        if self.shutting_down.load(Ordering::SeqCst)
                            && !interrupt_flag.load(Ordering::SeqCst)
                        {
                            break (
                                ChatTurnStatus::Interrupted,
                                ChatMessageStatus::Completed,
                                None,
                                None,
                                Some(CHAT_SERVER_SHUTDOWN.to_string()),
                                false,
                            );
                        }
                        continue;
                    }
                    Ok(output) => {
                        if let Some(new_handle) = output.new_handle
                            && new_handle.is_object()
                        {
                            effects.runtime_handle =
                                ChatHandleUpdate::Upsert(AgentChatRuntimeHandleRecord {
                                    org_id: org_id.clone(),
                                    session_id: session_id.clone(),
                                    runtime_kind,
                                    handle_json: new_handle,
                                    updated_at: Utc::now(),
                                });
                        }
                        let buffered = partial_acc
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clone();
                        let raw_final = output.final_text.unwrap_or(buffered);
                        let (redacted_final, _) = ai_service.redact_text(&raw_final);
                        let clean_final = truncate_utf8_bytes(
                            redacted_final.replace('\0', "").trim(),
                            dispatch_core::MAX_CHAT_MESSAGE_CONTENT_LEN,
                        );
                        // Only the provider knows whether it stopped early. A result that
                        // finished despite a Stop is discarded at completion.
                        if output.interrupted {
                            break (
                                ChatTurnStatus::Interrupted,
                                ChatMessageStatus::Completed,
                                (!clean_final.is_empty()).then_some(clean_final),
                                output.model,
                                Some(current_interrupt_reason()),
                                false,
                            );
                        }
                        let final_body = if clean_final.is_empty() {
                            "Turn completed.".to_string()
                        } else {
                            clean_final
                        };
                        break (
                            ChatTurnStatus::Completed,
                            ChatMessageStatus::Completed,
                            Some(final_body),
                            output.model,
                            None,
                            false,
                        );
                    }
                    Err(ChatProviderError::Interrupted {
                        partial_text,
                        reason,
                    }) => {
                        let buffered = partial_acc
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clone();
                        let raw_partial = partial_text.unwrap_or(buffered);
                        let (redacted_partial, _) = ai_service.redact_text(&raw_partial);
                        let clean_partial = truncate_utf8_bytes(
                            redacted_partial.replace('\0', "").trim(),
                            dispatch_core::MAX_CHAT_MESSAGE_CONTENT_LEN,
                        );
                        let (redacted_reason, _) = ai_service.redact_text(&reason);
                        let clean_reason =
                            truncate_utf8_bytes(redacted_reason.replace('\0', "").trim(), 256);
                        break (
                            ChatTurnStatus::Interrupted,
                            ChatMessageStatus::Completed,
                            (!clean_partial.is_empty()).then_some(clean_partial),
                            None,
                            Some(if clean_reason.is_empty() {
                                "Interrupted by owner".to_string()
                            } else {
                                clean_reason
                            }),
                            false,
                        );
                    }
                    Err(ChatProviderError::Unconfigured) => {
                        break (
                            ChatTurnStatus::Unavailable,
                            ChatMessageStatus::Unavailable,
                            Some(
                                "The configured runtime harness provider is not configured on this server."
                                    .to_string(),
                            ),
                            None,
                            Some("provider unconfigured".to_string()),
                            false,
                        );
                    }
                    Err(err) => {
                        let (redacted_err, _) = ai_service.redact_text(&err.to_string());
                        let safe_err =
                            truncate_utf8_bytes(redacted_err.replace('\0', "").trim(), 512);
                        break (
                            ChatTurnStatus::Failed,
                            ChatMessageStatus::Error,
                            Some(format!("Turn failed: {safe_err}")),
                            None,
                            Some(safe_err),
                            true,
                        );
                    }
                }
            }
        } else {
            // Fallback to WorkspaceAiService when no live HarnessProvider is configured.
            let start_ev = ChatTurnEvent::TurnStarted {
                runtime_kind,
                model: persona.model.clone(),
                resumed_session: false,
            };
            if let Ok(persisted) = backend
                .append_chat_event(&AppendChatEventInput {
                    org_id: org_id.clone(),
                    session_id: session_id.clone(),
                    turn_id: Some(turn.id.clone()),
                    event_type: start_ev.kind().as_str().to_string(),
                    payload_json: start_ev.to_payload_json(),
                    mark_needs_attention: false,
                })
                .await
            {
                self.publish_session_event(&format_chat_event(persisted));
            }

            if interrupt_flag.load(Ordering::SeqCst) {
                (
                    ChatTurnStatus::Interrupted,
                    ChatMessageStatus::Completed,
                    None,
                    None,
                    Some(current_interrupt_reason()),
                    false,
                )
            } else {
                let (ai_res, _) = ai_service
                    .ask_agent(
                        org_id.as_str().to_string(),
                        persona,
                        grounded_context,
                        history,
                        prompt_text,
                    )
                    .await;
                if interrupt_flag.load(Ordering::SeqCst) {
                    // This harness cannot stop early, so any reply is a finished result.
                    (
                        ChatTurnStatus::Interrupted,
                        ChatMessageStatus::Completed,
                        None,
                        None,
                        Some(current_interrupt_reason()),
                        false,
                    )
                } else {
                    match ai_res {
                        Ok(resp) => {
                            let delta_ev = ChatTurnEvent::DeltaText {
                                delta: resp.reply.clone(),
                            };
                            effects.events.push(delta_ev);
                            (
                                ChatTurnStatus::Completed,
                                ChatMessageStatus::Completed,
                                Some(resp.reply),
                                resp.model,
                                None,
                                false,
                            )
                        }
                        Err(WorkspaceAiHarnessError::Unconfigured) => (
                            ChatTurnStatus::Unavailable,
                            ChatMessageStatus::Unavailable,
                            Some(
                                "Interactive agent chat is not configured on this server."
                                    .to_string(),
                            ),
                            None,
                            Some("provider unconfigured".to_string()),
                            false,
                        ),
                        Err(err) => {
                            let (redacted_err, _) = ai_service.redact_text(&err.to_string());
                            let safe_err =
                                truncate_utf8_bytes(redacted_err.replace('\0', "").trim(), 512);
                            (
                                ChatTurnStatus::Failed,
                                ChatMessageStatus::Error,
                                Some(format!("Agent turn failed: {safe_err}")),
                                None,
                                Some(safe_err),
                                true,
                            )
                        }
                    }
                }
            }
        };

        // The heartbeat owns guarded finalization on lease loss. Never checkpoint
        // or publish a stale provider result, even if it reported success.
        if lease_lost() {
            return;
        }
        let final_model = raw_final_model.and_then(|m| {
            let (r, _) = ai_service.redact_text(&m);
            let clean = truncate_utf8_bytes(r.replace('\0', "").trim(), MAX_CHAT_MODEL_NAME_BYTES);
            (!clean.is_empty()).then_some(clean)
        });
        let error_summary = raw_error_summary.and_then(|e| {
            let clean = truncate_utf8_bytes(e.replace('\0', "").trim(), 512);
            (!clean.is_empty()).then_some(clean)
        });

        // Snapshot opt-in isolated Git worktree into a hidden per-turn checkpoint ref.
        // Pass `parent_checkpoint_ref: None` so `GitChatWorktreeManager` commits on top of the
        // session's active checkpoint HEAD (`refs/dispatch/checkpoints/<session_id>/HEAD`),
        // preserving true Git parent lineage across rollbacks.
        //
        // An interrupted provider may have left partial edits, so its turn is checkpointed for
        // diff and rollback like a completed one. Only lease loss or shutdown prevents that.
        // A Stop that overtakes a completed result discards it, including its checkpoint.
        let wants_checkpoint = match final_turn_status {
            ChatTurnStatus::Completed => true,
            ChatTurnStatus::Interrupted => provider_ran,
            _ => false,
        };
        let mut created_checkpoint_ref: Option<String> = None;
        if !is_remote_host
            && let Some(ref worktree_path) = effective_working_dir
            && self.worktrees.is_configured()
            && wants_checkpoint
            && can_mutate_worktree(final_turn_status == ChatTurnStatus::Interrupted).await
        {
            match self
                .worktrees
                .create_checkpoint(
                    PathBuf::from(worktree_path).as_path(),
                    session_id,
                    turn.turn_seq,
                    None,
                )
                .await
            {
                Ok(snapshot) => {
                    if lease_lost() {
                        return;
                    }
                    created_checkpoint_ref = Some(snapshot.checkpoint_ref.clone());
                    let cp_ev = ChatTurnEvent::CheckpointCreated {
                        checkpoint_ref: snapshot.checkpoint_ref,
                        commit_sha: Some(snapshot.commit_sha),
                        summary: snapshot.summary,
                    };
                    effects.events.push(cp_ev);
                }
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        session_id = %session_id,
                        turn_id = %turn.id,
                        error = %err,
                        "failed to capture hidden git checkpoint for chat turn"
                    );
                }
            }
        }

        // The backend locks the turn before inserting the reply. Only the winner publishes.
        let agent_message = final_reply_text
            .filter(|s| !s.trim().is_empty())
            .map(|content| {
                let id = ChatMessageId::new(generate_random_hex_id("cmsg_")?)
                    .map_err(|_| OwnerError::Internal)?;
                Ok::<_, OwnerError>(AppendChatMessageInput {
                    id,
                    org_id: org_id.clone(),
                    session_id: session_id.clone(),
                    role: ChatMessageRole::Agent,
                    content,
                    model: final_model,
                    status: reply_status,
                })
            })
            .transpose();

        if lease_lost() {
            return;
        }
        match agent_message {
            Ok(agent_message) => {
                let mut input = CompleteChatTurnInput {
                    org_id: org_id.clone(),
                    session_id: session_id.clone(),
                    turn_id: turn.id.clone(),
                    status: final_turn_status,
                    agent_message,
                    checkpoint_ref: created_checkpoint_ref,
                    error_summary,
                    mark_needs_attention: mark_attention,
                };
                // The backend discards a finished result once a Stop is stored. Do the same
                // for a Stop that storage rejected, which only this process knows about.
                if final_turn_status != ChatTurnStatus::Interrupted
                    && interrupt_flag.load(Ordering::SeqCst)
                {
                    input = input.interrupted(current_interrupt_reason());
                    effects = ChatTurnEffects::default();
                }
                self.finalize_turn_safely(backend.as_ref(), &turn, input, effects)
                    .await
            }
            Err(_) => {
                self.emit_and_finalize_failed_turn(
                    backend.as_ref(),
                    &turn,
                    "Failed to allocate reply identifier".into(),
                )
                .await
            }
        }

        // Explicitly revoke ephemeral scoped MCP chat token before `_active_turn_guard` drops.
        if let Some(ref mut guard) = mcp_token_guard {
            guard.revoke_now().await;
        }
    }
}

struct EngineChatApprovalBridge {
    engine: ChatRuntimeEngine,
    backend: Arc<dyn OwnerBackend>,
    auth: AuthService,
    ai_service: WorkspaceAiService,
    org_id: OrgId,
    session: AgentChatSessionRecord,
    turn_id: ChatTurnId,
    worker_token_id: Option<CredentialId>,
    token_renew_interval: Duration,
}

#[async_trait::async_trait]
impl ChatApprovalBridge for EngineChatApprovalBridge {
    async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
        let (redacted_summary, _) = self.ai_service.redact_text(&req.summary);
        let safe_summary = truncate_utf8_bytes(&redacted_summary.replace('\0', ""), 512);
        let safe_repo = req.repository.map(|r| {
            let (redacted, _) = self.ai_service.redact_text(&r);
            truncate_utf8_bytes(&redacted.replace('\0', ""), 140)
        });

        let prepared = prepare_chat_approval_card(
            self.backend.as_ref(),
            &self.org_id,
            &self.session,
            &self.turn_id,
            req.action,
            &safe_summary,
            safe_repo.as_deref(),
            true,
        )
        .await;

        let Some((card_id, card, inbox_metadata)) = prepared else {
            // Product-scoped chats that failed `prepare_chat_approval_card` (e.g., git-write
            // actions without a bound repository, missing environment policy, or card validation
            // failure) MUST fail closed rather than bypassing ProductPolicy / Decision Inbox.
            // Unattached Workspace chats (`product_id.is_none()`) ALSO fail closed for privileged,
            // infrastructure, and deployment actions.
            if self.session.product_id.is_some()
                || req.action.is_privileged()
                || req.action.requires_exact_plan_approval()
                || req.action.requires_environment()
            {
                self.emit_blocked_approval(
                    "approval request blocked: missing required product or policy target context",
                )
                .await;
                return None;
            }

            // Non-privileged workspace / non-repo chat approval: create a first-class live
            // session-scoped approval resolvable directly from `/chat`.
            let Ok(raw_card_id) = generate_random_hex_id("card_") else {
                self.emit_blocked_approval(
                    "approval request blocked: failed to generate approval identifier",
                )
                .await;
                return None;
            };
            let Ok(card_id) = DecisionCardId::new(raw_card_id) else {
                self.emit_blocked_approval(
                    "approval request blocked: failed to generate approval identifier",
                )
                .await;
                return None;
            };

            let (tx, rx) = oneshot::channel::<ChatApprovalDecision>();
            let key = (
                self.org_id.clone(),
                self.session.id.clone(),
                card_id.clone(),
            );
            {
                let mut map = self
                    .engine
                    .pending_session_approvals
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                map.insert(
                    key.clone(),
                    PendingSessionApprovalEntry {
                        turn_id: self.turn_id.clone(),
                        created_at: std::time::Instant::now(),
                        waiter_claimed_by_owner: false,
                        dropped: false,
                        state: SessionApprovalState::Pending { tx },
                    },
                );
                prune_terminal_session_approvals(&mut map);
            }
            let map_ref = Arc::clone(&self.engine.pending_session_approvals);
            let stop_slot: Arc<StdMutex<Option<oneshot::Sender<()>>>> =
                Arc::new(StdMutex::new(None));
            let stop_slot_drop = Arc::clone(&stop_slot);
            let pending = PendingChatApproval::new(card_id.clone(), rx, move || {
                if let Some(stop_tx) = stop_slot_drop
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take()
                {
                    let _ = stop_tx.send(());
                }
                let mut map = map_ref.lock().unwrap_or_else(|e| e.into_inner());
                let Some(entry) = map.get_mut(&key) else {
                    return false;
                };
                if entry.dropped {
                    return false;
                }
                entry.dropped = true;
                if matches!(entry.state, SessionApprovalState::Pending { .. }) {
                    entry.state = SessionApprovalState::Cancelled;
                }
                !entry.waiter_claimed_by_owner
                    && !matches!(entry.state, SessionApprovalState::Resolving { .. })
            });

            let ev = ChatTurnEvent::ApprovalRequested {
                decision_card_id: Some(card_id),
                action: req.action,
                summary: safe_summary,
                repository: safe_repo,
            };
            #[cfg(test)]
            let injected_req_err = {
                let mut rem = self
                    .engine
                    .test_fail_session_approval_request_append_remaining
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if *rem > 0 {
                    *rem -= 1;
                    true
                } else {
                    false
                }
            };
            #[cfg(not(test))]
            let injected_req_err = false;

            let persisted_res = if injected_req_err {
                Err(OwnerError::Internal)
            } else {
                self.backend
                    .append_chat_event(&AppendChatEventInput {
                        org_id: self.org_id.clone(),
                        session_id: self.session.id.clone(),
                        turn_id: Some(self.turn_id.clone()),
                        event_type: ev.kind().as_str().to_string(),
                        payload_json: ev.to_payload_json(),
                        mark_needs_attention: true,
                    })
                    .await
            };
            let Ok(persisted) = persisted_res else {
                drop(pending);
                self.emit_blocked_approval(
                    "approval request blocked: failed to persist approval request",
                )
                .await;
                return None;
            };
            let item = format_chat_event(persisted);
            self.engine.publish_session_event(&item);
            if let Ok(Some(s)) = self
                .backend
                .get_chat_session(&self.org_id, &self.session.id)
                .await
            {
                self.engine.publish_org_event(org_event_from_session(
                    &s,
                    ev.kind().as_str(),
                    Some(self.turn_id.clone()),
                    Some(ChatTurnStatus::Running),
                ));
            }

            self.renew_worker_token().await;
            *stop_slot.lock().unwrap_or_else(|e| e.into_inner()) =
                self.spawn_worker_token_heartbeat();
            return Some(pending);
        };

        // Register the pending approval waiter and construct the RAII `PendingChatApproval`
        // BEFORE committing the Decision Inbox card to storage so an owner polling `/api/v1/inbox`
        // can never resolve the card before the waiter is registered. On DB error, dropping
        // `pending` removes the waiter via its `Drop` guard.
        let (tx, rx) = oneshot::channel::<ChatApprovalDecision>();
        let key = (self.org_id.clone(), card_id.clone());
        {
            let mut map = self
                .engine
                .pending_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.insert(key.clone(), tx);
        }
        let map_ref = Arc::clone(&self.engine.pending_approvals);
        let stop_slot: Arc<StdMutex<Option<oneshot::Sender<()>>>> = Arc::new(StdMutex::new(None));
        let stop_slot_drop = Arc::clone(&stop_slot);
        let pending = PendingChatApproval::new(card_id.clone(), rx, move || {
            if let Some(stop_tx) = stop_slot_drop
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
            {
                let _ = stop_tx.send(());
            }
            let mut map = map_ref.lock().unwrap_or_else(|e| e.into_inner());
            map.remove(&key).is_some()
        });

        if self
            .backend
            .create_decision_card_with_metadata(&card, &inbox_metadata)
            .await
            .is_err()
        {
            drop(pending);
            self.emit_blocked_approval("approval request blocked: failed to persist decision card")
                .await;
            return None;
        }

        let ev = ChatTurnEvent::ApprovalRequested {
            decision_card_id: Some(card_id),
            action: req.action,
            summary: safe_summary,
            repository: safe_repo,
        };
        if let Ok(persisted) = self
            .backend
            .append_chat_event(&AppendChatEventInput {
                org_id: self.org_id.clone(),
                session_id: self.session.id.clone(),
                turn_id: Some(self.turn_id.clone()),
                event_type: ev.kind().as_str().to_string(),
                payload_json: ev.to_payload_json(),
                mark_needs_attention: true,
            })
            .await
        {
            let item = format_chat_event(persisted);
            self.engine.publish_session_event(&item);
            if let Ok(Some(s)) = self
                .backend
                .get_chat_session(&self.org_id, &self.session.id)
                .await
            {
                self.engine.publish_org_event(org_event_from_session(
                    &s,
                    ev.kind().as_str(),
                    Some(self.turn_id.clone()),
                    Some(ChatTurnStatus::Running),
                ));
            }
        }

        self.renew_worker_token().await;
        *stop_slot.lock().unwrap_or_else(|e| e.into_inner()) = self.spawn_worker_token_heartbeat();
        Some(pending)
    }

    async fn cancel_approval(
        &self,
        decision_card_id: &DecisionCardId,
        _resolution: &str,
        reason: &str,
    ) -> CancelApprovalOutcome {
        // First handle live session-scoped workspace approvals atomically, awaiting any in-flight
        // owner resolution (`Resolving`) before deciding `Cancelled` vs `AlreadyResolved`.
        let session_key = (
            self.org_id.clone(),
            self.session.id.clone(),
            decision_card_id.clone(),
        );
        loop {
            enum SessionCancelStep {
                Return(CancelApprovalOutcome),
                Wait(Arc<Notify>),
                FallthroughDb,
            }
            let step = {
                let mut map = self
                    .engine
                    .pending_session_approvals
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                match map.get_mut(&session_key) {
                    Some(entry) => match &entry.state {
                        SessionApprovalState::Pending { .. } => {
                            entry.state = SessionApprovalState::Cancelled;
                            SessionCancelStep::Return(CancelApprovalOutcome::Cancelled)
                        }
                        SessionApprovalState::Resolving { done } => {
                            SessionCancelStep::Wait(Arc::clone(done))
                        }
                        SessionApprovalState::Resolved => {
                            SessionCancelStep::Return(CancelApprovalOutcome::AlreadyResolved)
                        }
                        SessionApprovalState::Cancelled => {
                            SessionCancelStep::Return(CancelApprovalOutcome::Cancelled)
                        }
                    },
                    None => SessionCancelStep::FallthroughDb,
                }
            };
            match step {
                SessionCancelStep::Return(outcome) => return outcome,
                SessionCancelStep::Wait(done) => {
                    let notified = done.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    // Re-check under the lock after enabling the waiter so a notify_waiters()
                    // between releasing the lock above and enable() can never be missed.
                    let still_resolving = {
                        let map = self
                            .engine
                            .pending_session_approvals
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        map.get(&session_key).is_some_and(|e| {
                            matches!(
                                &e.state,
                                SessionApprovalState::Resolving { done: cur }
                                    if Arc::ptr_eq(cur, &done)
                            )
                        })
                    };
                    if still_resolving {
                        notified.await;
                    }
                }
                SessionCancelStep::FallthroughDb => break,
            }
        }

        let (redacted_reason, _) = self.ai_service.redact_text(reason);
        let clean_reason = truncate_utf8_bytes(redacted_reason.replace('\0', "").trim(), 256);
        let note = if clean_reason.is_empty() {
            "Approval request closed before owner resolution".to_string()
        } else {
            clean_reason
        };
        let input = ResolveDecisionCardInput {
            action: InboxResolutionAction::RequestChanges,
            selected_option: None,
            note: Some(note),
            terminal_outcome: None,
            operator_id: "system:chat-runtime".to_string(),
        };
        map_cancel_decision_card_result(
            self.backend
                .resolve_decision_card_atomic(&self.org_id, decision_card_id, &input)
                .await
                .map(|_| ()),
        )
    }

    async fn on_approval_wait_finished(&self) -> bool {
        self.renew_worker_token().await;
        true
    }
}

fn map_cancel_decision_card_result(res: Result<(), OwnerError>) -> CancelApprovalOutcome {
    match res {
        Ok(()) => CancelApprovalOutcome::Cancelled,
        Err(OwnerError::Conflict(DECISION_CARD_ALREADY_RESOLVED_ERR)) => {
            CancelApprovalOutcome::AlreadyResolved
        }
        Err(_) => CancelApprovalOutcome::Failed,
    }
}

impl EngineChatApprovalBridge {
    async fn renew_worker_token(&self) {
        let Some(ref token_id) = self.worker_token_id else {
            return;
        };
        const RETRY_BACKOFFS_MS: [Option<u64>; 3] = [Some(50), Some(100), None];
        for (attempt, backoff_ms) in RETRY_BACKOFFS_MS.into_iter().enumerate() {
            match self
                .auth
                .extend_worker_token_expiry(token_id, EPHEMERAL_CHAT_MCP_TOKEN_TTL_SECS)
                .await
            {
                Ok(_) => return,
                Err(err) => {
                    tracing::warn!(
                        org_id = %self.org_id,
                        session_id = %self.session.id,
                        turn_id = %self.turn_id,
                        token_id = %token_id,
                        attempt = attempt + 1,
                        error = ?err,
                        "failed to renew ephemeral chat worker token expiry"
                    );
                    let Some(delay_ms) = backoff_ms else {
                        return;
                    };
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
            }
        }
    }

    fn spawn_worker_token_heartbeat(&self) -> Option<oneshot::Sender<()>> {
        let token_id = self.worker_token_id.clone()?;
        let auth = self.auth.clone();
        let org_id = self.org_id.clone();
        let session_id = self.session.id.clone();
        let turn_id = self.turn_id.clone();
        let interval = self.token_renew_interval.max(Duration::from_millis(10));
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(interval);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Skip immediate first tick since `renew_worker_token` already ran at wait entry.
            tick.tick().await;
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop_rx => break,
                    _ = tick.tick() => {
                        let res = tokio::select! {
                            biased;
                            _ = &mut stop_rx => break,
                            res = auth.extend_worker_token_expiry(
                                &token_id,
                                EPHEMERAL_CHAT_MCP_TOKEN_TTL_SECS,
                            ) => res,
                        };
                        match res {
                            Ok(true) => {}
                            Ok(false) => break,
                            Err(err) => {
                                tracing::warn!(
                                    org_id = %org_id,
                                    session_id = %session_id,
                                    turn_id = %turn_id,
                                    token_id = %token_id,
                                    error = ?err,
                                    "failed to renew ephemeral chat worker token expiry on heartbeat"
                                );
                            }
                        }
                    }
                }
            }
        });
        Some(stop_tx)
    }

    async fn emit_blocked_approval(&self, reason: &str) {
        let declined = ChatTurnEvent::ApprovalResolved {
            decision_card_id: None,
            approved: false,
            resolution: "declined".to_string(),
            reason: Some(reason.to_string()),
        };
        if let Ok(persisted) = self
            .backend
            .append_chat_event(&AppendChatEventInput {
                org_id: self.org_id.clone(),
                session_id: self.session.id.clone(),
                turn_id: Some(self.turn_id.clone()),
                event_type: declined.kind().as_str().to_string(),
                payload_json: declined.to_payload_json(),
                mark_needs_attention: true,
            })
            .await
        {
            let item = format_chat_event(persisted);
            self.engine.publish_session_event(&item);
            if let Ok(Some(s)) = self
                .backend
                .get_chat_session(&self.org_id, &self.session.id)
                .await
            {
                self.engine.publish_org_event(org_event_from_session(
                    &s,
                    declined.kind().as_str(),
                    Some(self.turn_id.clone()),
                    Some(ChatTurnStatus::Running),
                ));
            }
        }
    }
}

fn sanitize_chat_event(
    ai_service: &WorkspaceAiService,
    event: ChatTurnEvent,
) -> (ChatTurnEvent, bool) {
    let redact = |s: &str, max_bytes: usize| -> String {
        let (r, _) = ai_service.redact_text(s);
        truncate_utf8_bytes(&r.replace('\0', ""), max_bytes)
    };
    match event {
        ChatTurnEvent::TurnStarted {
            runtime_kind,
            model,
            resumed_session,
        } => (
            ChatTurnEvent::TurnStarted {
                runtime_kind,
                model: model.map(|m| redact(&m, 128)),
                resumed_session,
            },
            false,
        ),
        ChatTurnEvent::DeltaText { delta } => (
            ChatTurnEvent::DeltaText {
                delta: redact(&delta, dispatch_core::MAX_CHAT_MESSAGE_CONTENT_LEN),
            },
            false,
        ),
        ChatTurnEvent::ToolCallStarted {
            call_id,
            tool_name,
            summary,
        } => (
            ChatTurnEvent::ToolCallStarted {
                call_id: redact(&call_id, 128),
                tool_name: redact(&tool_name, 128),
                summary: summary.map(|s| redact(&s, 512)),
            },
            false,
        ),
        ChatTurnEvent::ToolCallCompleted {
            call_id,
            tool_name,
            succeeded,
            summary,
        } => (
            ChatTurnEvent::ToolCallCompleted {
                call_id: redact(&call_id, 128),
                tool_name: redact(&tool_name, 128),
                succeeded,
                summary: summary.map(|s| redact(&s, 512)),
            },
            false,
        ),
        ChatTurnEvent::ApprovalRequested {
            decision_card_id,
            action,
            summary,
            repository,
        } => (
            ChatTurnEvent::ApprovalRequested {
                decision_card_id,
                action,
                summary: redact(&summary, 512),
                repository: repository.map(|r| redact(&r, 140)),
            },
            true,
        ),
        ChatTurnEvent::ApprovalResolved {
            decision_card_id,
            approved,
            resolution,
            reason,
        } => (
            ChatTurnEvent::ApprovalResolved {
                decision_card_id,
                approved,
                resolution: redact(&resolution, 256),
                reason: reason.map(|r| redact(&r, 512)),
            },
            false,
        ),
        ChatTurnEvent::CheckpointCreated {
            checkpoint_ref,
            commit_sha,
            summary,
        } => (
            ChatTurnEvent::CheckpointCreated {
                checkpoint_ref: redact(&checkpoint_ref, 256),
                commit_sha: commit_sha.map(|s| redact(&s, 64)),
                summary: summary.map(|s| redact(&s, 256)),
            },
            false,
        ),
        ChatTurnEvent::ContextUsageUpdated {
            used_tokens,
            max_tokens,
        } => (
            ChatTurnEvent::ContextUsageUpdated {
                used_tokens,
                max_tokens: max_tokens.max(1),
            },
            false,
        ),
        ChatTurnEvent::ContextCompacted {
            used_tokens,
            max_tokens,
            compacted_at,
            summary,
            compacted_through_message_seq,
            preserve_runtime_handle,
        } => (
            ChatTurnEvent::ContextCompacted {
                used_tokens,
                max_tokens: max_tokens.max(1),
                compacted_at,
                summary: summary.map(|s| redact(&s, 2400)),
                compacted_through_message_seq,
                preserve_runtime_handle,
            },
            false,
        ),
        ChatTurnEvent::SubAgentUpdated {
            sub_agent_id,
            role,
            status,
            summary,
        } => (
            ChatTurnEvent::SubAgentUpdated {
                sub_agent_id: redact(&sub_agent_id, 128),
                role: redact(&role, 128),
                status: redact(&status, 32),
                summary: summary.map(|s| redact(&s, 512)),
            },
            false,
        ),
        ChatTurnEvent::CommsRoomOpened {
            room_id,
            title,
            topic,
            participant_agent_ids,
        } => (
            ChatTurnEvent::CommsRoomOpened {
                room_id,
                title: redact(&title, dispatch_core::MAX_COMMS_ROOM_TITLE_LEN),
                topic: redact(&topic, dispatch_core::MAX_COMMS_ROOM_TOPIC_LEN),
                participant_agent_ids,
            },
            false,
        ),
        ChatTurnEvent::CommsRoomClosed {
            room_id,
            title,
            summary,
            closed_by_agent_name,
        } => (
            ChatTurnEvent::CommsRoomClosed {
                room_id,
                title: redact(&title, dispatch_core::MAX_COMMS_ROOM_TITLE_LEN),
                summary: summary.map(|s| redact(&s, 2000)),
                closed_by_agent_name: closed_by_agent_name.map(|s| redact(&s, 128)),
            },
            true,
        ),
        ChatTurnEvent::QuestionRequested {
            question_id,
            source_kind,
            comms_room_id,
            comms_room_title,
            title,
        } => (
            ChatTurnEvent::QuestionRequested {
                question_id,
                source_kind,
                comms_room_id,
                comms_room_title: comms_room_title
                    .map(|s| redact(&s, dispatch_core::MAX_COMMS_ROOM_TITLE_LEN)),
                title: redact(&title, 160),
            },
            true,
        ),
        ChatTurnEvent::QuestionAnswered {
            question_id,
            source_kind,
            comms_room_id,
            status,
        } => (
            ChatTurnEvent::QuestionAnswered {
                question_id,
                source_kind,
                comms_room_id,
                status,
            },
            false,
        ),
        ChatTurnEvent::TurnCompleted { final_text, model } => (
            ChatTurnEvent::TurnCompleted {
                final_text: redact(&final_text, dispatch_core::MAX_CHAT_MESSAGE_CONTENT_LEN),
                model: model.map(|m| redact(&m, 128)),
            },
            false,
        ),
        ChatTurnEvent::TurnInterrupted {
            partial_text,
            reason,
        } => (
            ChatTurnEvent::TurnInterrupted {
                partial_text: partial_text
                    .map(|p| redact(&p, dispatch_core::MAX_CHAT_MESSAGE_CONTENT_LEN)),
                reason: redact(&reason, 256),
            },
            false,
        ),
        ChatTurnEvent::TurnFailed { error, retryable } => (
            ChatTurnEvent::TurnFailed {
                error: redact(&error, 512),
                retryable,
            },
            true,
        ),
    }
}

#[allow(clippy::too_many_arguments)]
async fn prepare_chat_approval_card(
    backend: &dyn OwnerBackend,
    org_id: &OrgId,
    session: &AgentChatSessionRecord,
    turn_id: &ChatTurnId,
    action: ActionType,
    summary: &str,
    repository: Option<&str>,
    live_pause: bool,
) -> Option<(DecisionCardId, DecisionCard, Value)> {
    // Require an explicit product scope; never attach workspace chats to an arbitrary product.
    let product_id = session.product_id.clone()?;

    // Never silently downgrade privileged actions (such as ModifyInfrastructure, DeployProduction,
    // or DeployStaging) into ManageTickets: fail closed when required target context is absent.
    if action.requires_exact_plan_approval() {
        return None;
    }

    let repo_id = repository
        .or(session.repository.as_deref())
        .and_then(|r| RepoIdentifier::parse(r).ok());
    // Allow non-privileged local inspection/test actions (`ReadRepo`, `RunTests`) on
    // Product/Project/Ticket-scoped chats without a bound repository by issuing a
    // clarification approval card; all git-write / deploy / infra actions still fail closed.
    let non_repo_local_action =
        repo_id.is_none() && matches!(action, ActionType::RunTests | ActionType::ReadRepo);
    if action.requires_repository() && repo_id.is_none() && !non_repo_local_action {
        return None;
    }

    let target_environment = if action.requires_environment() {
        let required_tier = match action {
            ActionType::DeployStaging => EnvironmentTier::Staging,
            ActionType::DeployProduction => EnvironmentTier::Production,
            _ => return None,
        };
        let policy = backend
            .get_product_policy(org_id, &product_id)
            .await
            .ok()??;
        let matched = policy
            .scope
            .environments()
            .iter()
            .find(|env| env.tier() == required_tier && env.allows_action(action))
            .cloned()?;
        Some(matched)
    } else {
        None
    };

    let card_id = DecisionCardId::new(generate_random_hex_id("card_").ok()?).ok()?;
    let clean_summary = if summary.trim().is_empty() {
        "Agent requested approval to perform a guarded chat action.".to_string()
    } else {
        summary.trim().to_string()
    };
    let card_kind = if non_repo_local_action {
        DecisionCardKind::ClarificationQuestion {
            question: clean_summary.clone(),
            options: vec!["Approve action".to_string(), "Reject action".to_string()],
        }
    } else {
        DecisionCardKind::PlanActionApproval {
            summary: clean_summary.clone(),
            action,
            target_environment,
            repository: if action.requires_repository() {
                repo_id
            } else {
                None
            },
        }
    };
    let card = DecisionCard::new(
        card_id.clone(),
        org_id.clone(),
        product_id,
        format!("Chat Approval Request: {}", session.title),
        card_kind,
    )
    .ok()?
    .with_context(
        session.project_id.clone(),
        session.ticket_id.clone(),
        Some(session.agent_id.clone()),
    )
    .ok()?;

    let inbox_metadata = json!({
        "why_you": "The agent requested owner approval under chat autonomy guardrails before proceeding with a guarded action.",
        "recommendation": "Review the requested action and approve or reject it in the Decision Inbox.",
        "impact": clean_summary,
        "after_your_answer": "Resolving this card records an ApprovalResolved event on the linked chat session stream.",
        "options": ["Approve action", "Reject action"],
        "option_outcomes": {
            "Approve action": "approve",
            "Reject action": "reject"
        },
        "chat_approval": {
            "session_id": session.id.as_str(),
            "turn_id": turn_id.as_str(),
            "agent_id": session.agent_id.as_str(),
            "action": action,
            "live_pause": live_pause,
        }
    });

    Some((card_id, card, inbox_metadata))
}

async fn persist_chat_approval_card(
    backend: &dyn OwnerBackend,
    org_id: &OrgId,
    session: &AgentChatSessionRecord,
    turn_id: &ChatTurnId,
    action: ActionType,
    summary: &str,
    repository: Option<&str>,
) -> Option<DecisionCardId> {
    let (card_id, card, inbox_metadata) = prepare_chat_approval_card(
        backend, org_id, session, turn_id, action, summary, repository, false,
    )
    .await?;
    backend
        .create_decision_card_with_metadata(&card, &inbox_metadata)
        .await
        .ok()?;
    Some(card_id)
}

pub(crate) fn format_chat_turn(rec: AgentChatTurnRecord) -> AgentChatTurnItem {
    AgentChatTurnItem {
        id: rec.id,
        session_id: rec.session_id,
        turn_seq: rec.turn_seq,
        mode: rec.mode,
        status: rec.status,
        owner_message_id: rec.owner_message_id,
        agent_message_id: rec.agent_message_id,
        checkpoint_ref: rec.checkpoint_ref,
        error_summary: rec.error_summary,
        created_at: rec.created_at,
        started_at: rec.started_at,
        completed_at: rec.completed_at,
    }
}

pub(crate) fn format_chat_event(rec: AgentChatEventRecord) -> AgentChatEventItem {
    AgentChatEventItem {
        org_id: rec.org_id,
        session_id: rec.session_id,
        seq: rec.seq,
        turn_id: rec.turn_id,
        event_type: rec.event_type,
        payload: rec.payload_json,
        created_at: rec.created_at,
    }
}

fn format_chat_message(rec: super::backend::AgentChatMessageRecord) -> AgentChatMessageItem {
    AgentChatMessageItem {
        id: rec.id,
        session_id: rec.session_id,
        seq: rec.seq,
        role: rec.role,
        content: rec.content,
        model: rec.model,
        status: rec.status,
        created_at: rec.created_at,
    }
}

pub(crate) fn org_event_from_session(
    session: &AgentChatSessionRecord,
    kind: &str,
    turn_id: Option<ChatTurnId>,
    turn_status: Option<ChatTurnStatus>,
) -> OrgChatStreamEvent {
    org_event_from_session_with_turns(session, kind, turn_id, turn_status, Vec::new())
}

pub(crate) fn org_event_from_session_with_turns(
    session: &AgentChatSessionRecord,
    kind: &str,
    turn_id: Option<ChatTurnId>,
    turn_status: Option<ChatTurnStatus>,
    active_turn_ids: Vec<ChatTurnId>,
) -> OrgChatStreamEvent {
    let unread_count = (session.latest_event_seq - session.last_read_seq).max(0) as u64;
    OrgChatStreamEvent {
        org_id: session.org_id.clone(),
        session_id: session.id.clone(),
        kind: kind.to_string(),
        needs_attention: session.needs_attention,
        pending_approval_count: session.pending_approval_count,
        pending_question_count: session.pending_question_count,
        last_read_seq: session.last_read_seq,
        latest_event_seq: session.latest_event_seq,
        unread_count,
        snoozed_until: session.snoozed_until,
        turn_id,
        turn_status,
        active_turn_ids,
        timestamp: Utc::now(),
    }
}

fn map_provider_control_err(err: ChatProviderError) -> OwnerError {
    match err {
        ChatProviderError::UnsupportedCapability(_) => {
            OwnerError::Conflict("runtime provider does not support this capability")
        }
        ChatProviderError::TurnNotRunning => {
            OwnerError::Conflict("target chat turn is not actively running")
        }
        ChatProviderError::Unconfigured => {
            OwnerError::Conflict("runtime provider is not configured")
        }
        _ => OwnerError::Conflict("failed to deliver control command to runtime provider"),
    }
}

fn map_worktree_err(err: WorktreeError) -> OwnerError {
    match err {
        WorktreeError::Unconfigured => {
            OwnerError::Conflict("isolated chat worktrees are not configured on this server")
        }
        WorktreeError::RepositoryUnavailable => {
            OwnerError::Conflict("repository source is not available on this server")
        }
        WorktreeError::InvalidRef(_) => {
            OwnerError::BadRequest("invalid Git worktree or checkpoint reference")
        }
        WorktreeError::GitCommandFailed(_) => {
            OwnerError::Conflict("git checkpoint operation failed")
        }
    }
}

fn generate_random_hex_id(prefix: &str) -> Result<String, OwnerError> {
    let mut bytes = [0u8; 8];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| OwnerError::Internal)?;
    let mut out = String::with_capacity(prefix.len() + 16);
    out.push_str(prefix);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    Ok(out)
}

fn truncate_utf8_bytes(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    input[..end].to_string()
}

fn recent_chat_history(
    all_messages: &[AgentChatMessageRecord],
    turns: &[AgentChatTurnRecord],
    current_turn_seq: i64,
    compacted_through_seq: Option<i64>,
    compacted_at_ts: Option<chrono::DateTime<Utc>>,
    ai_service: &WorkspaceAiService,
) -> Vec<(String, String)> {
    // Prompt sequence reflects enqueue order. Join replies to executed sends in
    // turn order instead. A completed steer may have arrived after this send
    // queued, but was already delivered to the provider on the previous turn.
    let mut messages: HashMap<_, _> = all_messages.iter().map(|m| (&m.id, m)).collect();
    let mut ordered = Vec::new();
    for turn in turns {
        let prompt = turn
            .owner_message_id
            .as_ref()
            .and_then(|id| messages.remove(id));
        let reply = turn
            .agent_message_id
            .as_ref()
            .and_then(|id| messages.remove(id));
        let executed = match turn.mode {
            ChatTurnMode::Send => {
                turn.turn_seq < current_turn_seq
                    && turn.started_at.is_some()
                    && turn.status.is_terminal()
            }
            ChatTurnMode::Steer => turn.status == ChatTurnStatus::Completed,
        };
        if executed {
            ordered.extend(prompt);
            ordered.extend(reply);
        }
    }
    // Legacy synchronous exchanges and rollback notices have no turn row.
    // Insert them at their original position without splitting queued pairs.
    if !messages.is_empty() {
        let mut standalone = all_messages
            .iter()
            .filter(|m| messages.contains_key(&m.id))
            .peekable();
        let mut merged = Vec::with_capacity(ordered.len() + messages.len());
        for message in ordered {
            if message.role == ChatMessageRole::Owner {
                while let Some(prior) = standalone.next_if(|m| m.seq < message.seq) {
                    merged.push(prior);
                }
            }
            merged.push(message);
        }
        merged.extend(standalone);
        ordered = merged;
    }
    ordered
        .into_iter()
        .filter(|m| {
            (m.role != ChatMessageRole::Agent || m.status == ChatMessageStatus::Completed)
                && match compacted_through_seq {
                    Some(boundary) => m.seq > boundary,
                    None => compacted_at_ts.is_none_or(|ts| m.created_at >= ts),
                }
        })
        .rev()
        .take(MAX_CHAT_HISTORY_TURNS)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .map(|m| {
            let (safe, _) = ai_service.redact_text(&m.content);
            (
                m.role.as_str().to_string(),
                truncate_utf8_bytes(&safe, MAX_CHAT_HISTORY_TURN_BYTES),
            )
        })
        .collect()
}

/// Constructs a bounded, secret-redacted bulleted summary of compacted earlier messages
/// so fresh post-compaction provider contexts preserve owner goals and assistant conclusions.
fn build_compaction_summary(
    compacted_messages: &[super::backend::AgentChatMessageRecord],
    retained_trailing_count: usize,
    compacted_through_seq: Option<i64>,
) -> String {
    const MAX_SUMMARY_BYTES: usize = 2400;
    const MAX_BULLET_BYTES: usize = 220;
    const MAX_BULLETS: usize = 8;

    let usable: Vec<&super::backend::AgentChatMessageRecord> = compacted_messages
        .iter()
        .filter(|m| {
            !(m.role == ChatMessageRole::Agent && m.status != ChatMessageStatus::Completed)
                && !m.content.trim().is_empty()
        })
        .collect();

    if usable.is_empty() {
        return match compacted_through_seq {
            Some(seq) => format!(
                "Conversation context through message #{seq} was compacted. Continue cleanly from the most recent messages below."
            ),
            None => "Conversation context compacted (no prior messages).".to_string(),
        };
    }

    let redactor = Redactor::new();
    // Pick up to MAX_BULLETS representative highlights: anchor with the first owner request,
    // then walk newest-first so the most recent compacted exchanges right before the retained
    // window are never dropped when `usable.len() > MAX_BULLETS`.
    let mut selected: Vec<&super::backend::AgentChatMessageRecord> = Vec::new();
    if let Some(first_owner) = usable.iter().find(|m| m.role == ChatMessageRole::Owner) {
        selected.push(*first_owner);
    }
    for msg in usable.iter().rev() {
        if selected.len() >= MAX_BULLETS {
            break;
        }
        if !selected.iter().any(|existing| existing.id == msg.id) {
            selected.push(*msg);
        }
    }
    selected.sort_by_key(|m| m.seq);

    let mut out = String::new();
    if let Some(seq) = compacted_through_seq {
        if retained_trailing_count > 0 {
            out.push_str(&format!(
                "Compacted conversation summary (messages #1..=#{seq}; last {retained_trailing_count} messages retained verbatim below):\n"
            ));
        } else {
            out.push_str(&format!(
                "Compacted conversation summary (messages #1..=#{seq}):\n"
            ));
        }
    } else {
        out.push_str("Compacted conversation summary:\n");
    }

    for msg in selected {
        let redacted =
            String::from_utf8_lossy(&redactor.redact_str(&msg.content).redacted_bytes).into_owned();
        let collapsed = redacted
            .replace('\0', "")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if collapsed.is_empty() {
            continue;
        }
        let snippet = truncate_utf8_bytes(&collapsed, MAX_BULLET_BYTES);
        let role_label = match msg.role {
            ChatMessageRole::Owner => "Owner",
            ChatMessageRole::Agent => "Assistant",
            ChatMessageRole::System => "System",
        };
        let line = format!("- {role_label} (#{}): {snippet}\n", msg.seq);
        if out.len() + line.len() > MAX_SUMMARY_BYTES {
            break;
        }
        out.push_str(&line);
    }

    truncate_utf8_bytes(out.trim_end(), MAX_SUMMARY_BYTES)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::InMemoryOwnerBackend;
    use crate::owner::backend::NewChatSessionInput;
    use dispatch_core::{
        Agent, AgentId, ChatAutonomyMode, ChatScopeKind, Organization, RuntimeKind, ServerConfig,
        Team, TeamId,
    };

    #[tokio::test]
    async fn session_subscription_closes_when_engine_drops() {
        let engine = ChatRuntimeEngine::from_env_map(&HashMap::new());
        let mut subscription = engine.subscribe_session(
            &OrgId::new("org_bus").unwrap(),
            &ChatSessionId::new("cses_bus").unwrap(),
        );
        drop(engine);
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), subscription.recv()).await,
            Ok(Err(broadcast::error::RecvError::Closed))
        ));
    }

    async fn seeded_chat() -> (Arc<InMemoryOwnerBackend>, OrgId, ChatSessionId) {
        let backend = Arc::new(InMemoryOwnerBackend::new());
        let org_id = OrgId::new("org_orphan_int").unwrap();
        backend
            .seed_organization(
                Organization::new(org_id.clone(), "Orphan Test Org", "orphan-test-org").unwrap(),
            )
            .await
            .unwrap();
        let team_id = TeamId::new("team_orphan").unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Eng", "ENG").unwrap())
            .await
            .unwrap();
        let agent_id = AgentId::new("agent_orphan").unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_id.clone(),
                    org_id.clone(),
                    team_id,
                    "Builder",
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let session_id = ChatSessionId::new("chat_orphan_int").unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: session_id.clone(),
                org_id: org_id.clone(),
                agent_id: agent_id.clone(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                title: "Orphan interrupt test".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: Some(ChatAutonomyMode::PlanReadOnly),
            })
            .await
            .unwrap();

        (backend, org_id, session_id)
    }

    struct ChatFixture {
        backend: Arc<InMemoryOwnerBackend>,
        org: OrgId,
        session: ChatSessionId,
        owner: OwnerService,
        auth: AuthService,
        ai: WorkspaceAiService,
        engine: ChatRuntimeEngine,
        provider: Arc<crate::runtime::MockHarnessProvider>,
    }

    impl ChatFixture {
        async fn new() -> Self {
            let (backend, org, session) = seeded_chat().await;
            let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
            let owner = OwnerService::new(backend.clone(), cfg.clone());
            let provider = Arc::new(crate::runtime::MockHarnessProvider::new(
                RuntimeKind::Codex,
                crate::runtime::HarnessCapabilities {
                    supports_interrupt: true,
                    supports_steer: true,
                    ..Default::default()
                },
            ));
            let engine = ChatRuntimeEngine::new(
                HarnessProviderRegistry::new(),
                Arc::new(NoopChatWorktreeManager),
            )
            .with_provider(provider.clone());
            Self {
                backend,
                org,
                session,
                owner,
                auth: AuthService::in_memory(cfg),
                ai: WorkspaceAiService::unconfigured(),
                engine,
                provider,
            }
        }

        async fn enqueue(&self, label: &str) -> ChatTurnId {
            let id = ChatTurnId::new(format!("turn_{label}")).unwrap();
            self.backend
                .enqueue_chat_turn(&EnqueueChatTurnInput {
                    turn_id: id.clone(),
                    owner_message_id: ChatMessageId::new(format!("cmsg_{label}")).unwrap(),
                    org_id: self.org.clone(),
                    session_id: self.session.clone(),
                    mode: ChatTurnMode::Send,
                    initial_status: ChatTurnStatus::Queued,
                    content: label.into(),
                })
                .await
                .unwrap();
            id
        }

        async fn claim(&self) -> AgentChatTurnRecord {
            self.backend
                .claim_next_queued_chat_turn(&self.org, &self.session)
                .await
                .unwrap()
                .claimed
                .unwrap()
        }

        async fn drain(&self) {
            self.engine
                .clone()
                .run_session_drain_loop(
                    self.owner.clone(),
                    self.auth.clone(),
                    self.ai.clone(),
                    self.org.clone(),
                    "Test".into(),
                    self.session.clone(),
                )
                .await;
        }

        async fn turn(&self, id: &ChatTurnId) -> AgentChatTurnRecord {
            self.backend
                .get_chat_turn(&self.org, &self.session, id)
                .await
                .unwrap()
                .unwrap()
        }

        async fn history_before(&self, id: &ChatTurnId) -> Vec<String> {
            let messages = self
                .backend
                .list_chat_messages_for_session(&self.org, &self.session)
                .await
                .unwrap();
            let turns = self
                .backend
                .list_chat_turns_for_session(&self.org, &self.session)
                .await
                .unwrap();
            recent_chat_history(
                &messages,
                &turns,
                self.turn(id).await.turn_seq,
                None,
                None,
                &self.ai,
            )
            .into_iter()
            .map(|(_, text)| text)
            .collect()
        }

        async fn events(&self) -> Vec<AgentChatEventRecord> {
            self.backend
                .list_chat_events_since(&self.org, &self.session, 0)
                .await
                .unwrap()
        }

        async fn event_types(&self) -> Vec<String> {
            self.events()
                .await
                .into_iter()
                .map(|event| event.event_type)
                .collect()
        }

        fn key(&self) -> (OrgId, ChatSessionId) {
            (self.org.clone(), self.session.clone())
        }

        /// Registers a claim as the turn this replica is running.
        fn activate(&self, claim: &AgentChatTurnRecord) {
            self.engine.active_turns.lock().unwrap().turns.insert(
                self.key(),
                ActiveTurnControl {
                    turn_id: claim.id.clone(),
                    runtime_kind: Some(RuntimeKind::Codex),
                    provider: None,
                    interrupt_requested: Default::default(),
                    interrupt_reason: Default::default(),
                    interrupt_acknowledged: Default::default(),
                },
            );
        }

        async fn stop(
            &self,
            id: &ChatTurnId,
            reason: &str,
        ) -> Result<InterruptChatTurnResponse, OwnerError> {
            self.engine
                .interrupt_turn(
                    &self.owner,
                    &self.ai,
                    Some(self.org.as_str()),
                    &self.session,
                    id,
                    InterruptChatTurnRequest {
                        reason: Some(reason.into()),
                    },
                )
                .await
        }

        fn completion(&self, claim: &AgentChatTurnRecord, reply: &str) -> CompleteChatTurnInput {
            CompleteChatTurnInput {
                org_id: self.org.clone(),
                session_id: self.session.clone(),
                turn_id: claim.id.clone(),
                status: ChatTurnStatus::Completed,
                agent_message: Some(AppendChatMessageInput {
                    id: ChatMessageId::new("cmsg_reply").unwrap(),
                    org_id: self.org.clone(),
                    session_id: self.session.clone(),
                    role: ChatMessageRole::Agent,
                    content: reply.into(),
                    model: None,
                    status: ChatMessageStatus::Completed,
                }),
                checkpoint_ref: Some("refs/dispatch/checkpoints/test/1".into()),
                error_summary: None,
                mark_needs_attention: false,
            }
        }

        fn fail_commits(&self, failures: usize, error: fn() -> OwnerError) {
            *self.backend.failing_chat_commits.lock().unwrap() =
                Some(crate::owner::memory::FailingChatCommits {
                    failures,
                    error,
                    attempts: Vec::new(),
                });
        }

        fn commit_attempts(&self) -> Vec<CompleteChatTurnInput> {
            let commits = self.backend.failing_chat_commits.lock().unwrap().take();
            commits.unwrap().attempts
        }
    }

    /// Runs turns on the mock, but rejects the first interrupts like a provider that is
    /// still starting, and lets a test act while the turn is running.
    struct ScriptedProvider {
        inner: Arc<crate::runtime::MockHarnessProvider>,
        rejections: usize,
        interrupts: StdMutex<Vec<String>>,
        on_run: Box<dyn Fn() + Send + Sync>,
    }

    impl ScriptedProvider {
        fn new(
            f: &ChatFixture,
            rejections: usize,
            on_run: impl Fn() + Send + Sync + 'static,
        ) -> Arc<Self> {
            Arc::new(Self {
                inner: f.provider.clone(),
                rejections,
                interrupts: Default::default(),
                on_run: Box::new(on_run),
            })
        }
    }

    #[async_trait::async_trait]
    impl HarnessProvider for ScriptedProvider {
        fn runtime_kind(&self) -> RuntimeKind {
            self.inner.runtime_kind()
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            self.inner.descriptor()
        }

        async fn run_turn(
            &self,
            req: ChatProviderTurnRequest,
            events: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<crate::runtime::ChatProviderTurnOutput, ChatProviderError> {
            (self.on_run)();
            self.inner.run_turn(req, events).await
        }

        async fn steer_turn(
            &self,
            session: &ChatSessionId,
            turn: &ChatTurnId,
            guidance: &str,
        ) -> Result<(), ChatProviderError> {
            self.inner.steer_turn(session, turn, guidance).await
        }

        async fn interrupt_turn(
            &self,
            session: &ChatSessionId,
            turn: &ChatTurnId,
            reason: &str,
        ) -> Result<(), ChatProviderError> {
            let attempts = {
                let mut interrupts = self.interrupts.lock().unwrap();
                interrupts.push(reason.into());
                interrupts.len()
            };
            if attempts <= self.rejections {
                return Err(ChatProviderError::TurnNotRunning);
            }
            let _ = self.inner.interrupt_turn(session, turn, reason).await;
            Ok(())
        }
    }

    fn wait_for_control() -> crate::runtime::MockTurnBehavior {
        crate::runtime::MockTurnBehavior::WaitForControl {
            initial_events: vec![],
            partial_text: "partial".into(),
            max_wait: Duration::from_secs(60),
            new_handle: None,
        }
    }

    fn init_checkout(root: &std::path::Path, refs: &[&str]) -> PathBuf {
        let wt = root.join("checkout");
        std::fs::create_dir(&wt).unwrap();
        let mut commands = vec![
            vec!["init", "-q"],
            vec![
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "commit",
                "-q",
                "--allow-empty",
                "-m",
                "initial",
            ],
        ];
        commands.extend(refs.iter().map(|name| vec!["update-ref", name, "HEAD"]));
        for args in commands {
            assert!(
                std::process::Command::new("git")
                    .current_dir(&wt)
                    .args(args)
                    .status()
                    .unwrap()
                    .success()
            );
        }
        wt
    }

    #[tokio::test]
    async fn chat_terminal_event_uses_committed_reply_and_ignores_provider_terminals() {
        let f = ChatFixture::new().await;
        let id = f.enqueue("first").await;
        f.provider
            .push_behavior(crate::runtime::MockTurnBehavior::Complete {
                events: vec![ChatTurnEvent::TurnFailed {
                    error: "premature".into(),
                    retryable: true,
                }],
                final_text: "committed answer".into(),
                model: None,
                new_handle: None,
                delay: Duration::ZERO,
            });
        let mut stream = f.engine.subscribe_session(&f.org, &f.session);
        let mut org_events = f.engine.subscribe_org();
        f.drain().await;
        let events = f.events().await;
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(
                    e.event_type.as_str(),
                    "turn_completed" | "turn_failed" | "turn_interrupted"
                ))
                .count(),
            1
        );
        let terminal = events.last().unwrap();
        assert_eq!(terminal.event_type, "turn_completed");
        let turn = f.turn(&id).await;
        let messages = f
            .backend
            .list_chat_messages_for_session(&f.org, &f.session)
            .await
            .unwrap();
        assert_eq!(turn.status, ChatTurnStatus::Completed);
        assert_eq!(turn.agent_message_id.as_ref(), Some(&messages[1].id));
        assert_eq!(terminal.payload_json["final_text"], messages[1].content);
        assert_eq!(org_events.try_recv().unwrap().kind, "turn_running");
        let org_event = org_events.try_recv().unwrap();
        assert_eq!(org_event.kind, "turn_completed");
        assert_eq!(org_event.latest_event_seq, terminal.seq);
        for event in events {
            assert_eq!(
                stream.rx.as_mut().unwrap().try_recv().unwrap().event_type,
                event.event_type
            );
        }
    }

    #[tokio::test]
    async fn chat_failed_commit_and_competing_interrupt_suppress_local_terminal() {
        for competing in [false, true] {
            let f = ChatFixture::new().await;
            let id = f.enqueue("race").await;
            let turn = f.claim().await;
            if competing {
                f.engine
                    .emit_and_finalize_interrupted_turn(f.backend.as_ref(), &turn, "winner".into())
                    .await;
            } else {
                f.backend.fail_after("complete_chat_turn_checked", 0);
            }
            // Simulate a late result after the worker's last pre-dispatch check.
            let mut stream = f.engine.subscribe_session(&f.org, &f.session);
            f.engine
                .finalize_turn_safely(
                    f.backend.as_ref(),
                    &turn,
                    CompleteChatTurnInput {
                        org_id: f.org.clone(),
                        session_id: f.session.clone(),
                        turn_id: turn.id.clone(),
                        status: ChatTurnStatus::Completed,
                        checkpoint_ref: None,
                        error_summary: None,
                        mark_needs_attention: false,
                        agent_message: Some(AppendChatMessageInput {
                            id: ChatMessageId::new("cmsg_late").unwrap(),
                            org_id: f.org.clone(),
                            session_id: f.session.clone(),
                            role: ChatMessageRole::Agent,
                            content: "late reply".into(),
                            model: None,
                            status: ChatMessageStatus::Completed,
                        }),
                    },
                    ChatTurnEffects::default(),
                )
                .await;
            assert!(matches!(
                stream.rx.as_mut().unwrap().try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            ));
            assert_eq!(f.events().await.len(), usize::from(competing));
            assert_eq!(
                f.backend
                    .list_chat_messages_for_session(&f.org, &f.session)
                    .await
                    .unwrap()
                    .len(),
                1
            );
            assert_eq!(
                f.turn(&id).await.status,
                if competing {
                    ChatTurnStatus::Interrupted
                } else {
                    ChatTurnStatus::Running
                }
            );
        }
    }

    #[tokio::test]
    async fn chat_storage_errors_fail_without_dispatching_a_fabricated_prompt() {
        for op in [
            "list_chat_messages_for_session",
            "list_teams_for_org",
            "get_agent",
            "list_agent_metadata_for_org",
            "list_chat_telemetry_events",
            "get_chat_runtime_handle",
        ] {
            let f = ChatFixture::new().await;
            let id = f.enqueue("prompt").await;
            f.backend.fail_after(op, 0);
            f.drain().await;
            let turn = f.turn(&id).await;
            assert!(f.provider.calls().is_empty(), "{op}");
            assert_eq!(turn.status, ChatTurnStatus::Failed, "{op}");
            assert!(
                turn.error_summary.unwrap().contains("Storage error"),
                "{op}"
            );
            assert_eq!(f.events().await.last().unwrap().event_type, "turn_failed");
        }
    }

    #[tokio::test]
    async fn queued_history_includes_late_reply_and_excludes_future_prompts() {
        let f = ChatFixture::new().await;
        f.enqueue("first").await;
        let a = f.claim().await;
        let b = f.enqueue("second").await;
        f.enqueue("future").await;
        f.engine
            .execute_single_turn(
                &f.owner,
                &f.auth,
                &f.ai,
                &f.org,
                "Test",
                &f.session,
                a,
                Arc::new(AtomicBool::new(false)),
                Arc::new(StdMutex::new(None)),
                None,
            )
            .await;
        let messages = f
            .backend
            .list_chat_messages_for_session(&f.org, &f.session)
            .await
            .unwrap();
        assert_eq!(
            f.turn(&b).await.owner_message_id.as_ref(),
            Some(&messages[1].id)
        );
        let turns = f
            .backend
            .list_chat_turns_for_session(&f.org, &f.session)
            .await
            .unwrap();
        let history = recent_chat_history(&messages, &turns, turns[1].turn_seq, None, None, &f.ai);
        assert_eq!(
            history,
            vec![
                ("owner".into(), "first".into()),
                ("agent".into(), "Mock turn completed.".into())
            ]
        );
        assert_eq!(
            recent_chat_history(
                &messages,
                &turns,
                turns[1].turn_seq,
                Some(messages[0].seq),
                None,
                &f.ai
            ),
            history[1..]
        );
    }

    #[tokio::test]
    async fn queued_history_pairs_prompts_with_replies_in_execution_order() {
        let f = ChatFixture::new().await;
        f.enqueue("first").await;
        f.enqueue("second").await;
        let third = f.enqueue("third").await;
        for text in ["reply one", "reply two"] {
            f.provider
                .push_behavior(crate::runtime::MockTurnBehavior::Complete {
                    events: vec![],
                    final_text: text.into(),
                    model: None,
                    new_handle: None,
                    delay: Duration::ZERO,
                });
        }
        f.drain().await;
        assert_eq!(
            f.history_before(&third).await,
            ["first", "reply one", "second", "reply two"]
        );
    }

    #[tokio::test]
    async fn queued_history_includes_completed_steer_sent_after_queueing() {
        let f = ChatFixture::new().await;
        f.enqueue("first").await;
        let first = f.claim().await;
        let second = f.enqueue("second").await;
        f.backend
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id: ChatTurnId::new("turn_steer").unwrap(),
                owner_message_id: ChatMessageId::new("cmsg_steer").unwrap(),
                org_id: f.org.clone(),
                session_id: f.session.clone(),
                mode: ChatTurnMode::Steer,
                initial_status: ChatTurnStatus::Completed,
                content: "steer".into(),
            })
            .await
            .unwrap();
        f.engine
            .execute_single_turn(
                &f.owner,
                &f.auth,
                &f.ai,
                &f.org,
                "Test",
                &f.session,
                first,
                Arc::new(AtomicBool::new(false)),
                Arc::new(StdMutex::new(None)),
                None,
            )
            .await;
        assert_eq!(
            f.history_before(&second).await,
            ["first", "Mock turn completed.", "steer"]
        );
    }

    #[tokio::test]
    async fn queued_history_excludes_cancelled_unstarted_send() {
        let f = ChatFixture::new().await;
        f.enqueue("first").await;
        let cancelled = f.enqueue("cancelled").await;
        let third = f.enqueue("third").await;
        f.backend
            .cancel_queued_chat_turn(&f.org, &f.session, &cancelled, "cancelled")
            .await
            .unwrap()
            .unwrap();
        f.drain().await;
        assert_eq!(
            f.history_before(&third).await,
            ["first", "Mock turn completed."]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn claim_errors_back_off_without_holding_a_host_slot_and_wake_on_notify() {
        let mut f = ChatFixture::new().await;
        let hosts = HostService::in_memory_default();
        f.engine = f.engine.with_host_service(hosts.clone());
        let id = f.enqueue("retry").await;
        f.backend.fail_after("claim_next_queued_chat_turn", 0);
        let run = f.drain();
        tokio::pin!(run);
        // Three consecutive failures should sleep 100, 200, then 400 ms.
        tokio::select! {
            _ = &mut run => panic!("claim error stranded the queued turn"),
            _ = tokio::time::sleep(Duration::from_millis(350)) => {}
        }
        assert_eq!(f.turn(&id).await.status, ChatTurnStatus::Queued);
        assert_eq!(
            hosts
                .scheduler()
                .snapshot(&f.org, &dispatch_core::HostId::local())
                .active_runs,
            0
        );
        f.backend.clear_failure();
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut run)
                .await
                .is_err()
        );
        f.engine.notify_waiting_session(&f.org, &f.session);
        tokio::time::timeout(Duration::from_millis(25), run)
            .await
            .unwrap();
        assert_eq!(f.turn(&id).await.status, ChatTurnStatus::Completed);
        assert_eq!(f.provider.calls().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn persistent_renewal_errors_interrupt_the_provider_at_the_chat_lease_deadline() {
        let mut f = ChatFixture::new().await;
        f.engine.lease_duration = Duration::from_millis(600);
        let id = f.enqueue("outage").await;
        f.provider
            .push_behavior(crate::runtime::MockTurnBehavior::WaitForControl {
                initial_events: vec![],
                partial_text: "partial".into(),
                max_wait: Duration::from_secs(60),
                new_handle: None,
            });
        // Let pre-dispatch confirmation succeed. Simulate storage expiry separately
        // because the in-memory backend uses UTC, independent of Tokio's test clock.
        f.backend.fail_after("renew_chat_turn_lease", 1);
        let run = f.drain();
        tokio::pin!(run);
        assert!(
            tokio::time::timeout(Duration::from_millis(590), &mut run)
                .await
                .is_err()
        );
        assert_eq!(f.provider.calls().len(), 1);
        assert_eq!(f.turn(&id).await.status, ChatTurnStatus::Running);
        f.backend.expire_chat_lease(&f.org, &f.session).await;
        tokio::time::timeout(Duration::from_millis(25), run)
            .await
            .expect("lease loss must interrupt a provider waiting for control");
        let turn = f.turn(&id).await;
        assert_eq!(turn.status, ChatTurnStatus::Interrupted);
        assert_eq!(turn.error_summary.as_deref(), Some(CHAT_LEASE_LOST));
    }

    #[tokio::test]
    async fn heartbeat_interrupts_live_provider_and_records_lease_loss() {
        let mut f = ChatFixture::new().await;
        f.engine.lease_duration = Duration::from_millis(75);
        let id = f.enqueue("live").await;
        f.provider
            .push_behavior(crate::runtime::MockTurnBehavior::WaitForControl {
                initial_events: vec![],
                partial_text: "partial".into(),
                max_wait: Duration::from_secs(60),
                new_handle: None,
            });
        let expire = async {
            while f.provider.calls().is_empty() {
                tokio::task::yield_now().await;
            }
            f.backend.expire_chat_lease(&f.org, &f.session).await;
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(f.drain(), expire);
        })
        .await
        .expect("provider must receive an interrupt before its timeout");
        let turn = f.turn(&id).await;
        assert_eq!(turn.status, ChatTurnStatus::Interrupted);
        assert_eq!(turn.error_summary.as_deref(), Some(CHAT_LEASE_LOST));
        assert!(turn.checkpoint_ref.is_none() && turn.agent_message_id.is_none());
        let events = f.events().await;
        let event = events.last().unwrap();
        assert_eq!(event.event_type, "turn_interrupted");
        assert_eq!(event.payload_json["reason"], CHAT_LEASE_LOST);
        assert_ne!(event.payload_json["reason"], "Interrupted by owner");
    }

    #[tokio::test]
    async fn pre_dispatch_lease_loss_finalizes_expired_claim_without_provider() {
        let f = ChatFixture::new().await;
        let id = f.enqueue("lost").await;
        let claim = f.claim().await;
        f.backend.expire_chat_lease(&f.org, &f.session).await;
        f.engine
            .execute_single_turn(
                &f.owner,
                &f.auth,
                &f.ai,
                &f.org,
                "Test",
                &f.session,
                claim,
                Arc::new(AtomicBool::new(false)),
                Arc::new(StdMutex::new(None)),
                None,
            )
            .await;
        assert!(f.provider.calls().is_empty());
        assert_eq!(
            f.turn(&id).await.error_summary.as_deref(),
            Some(CHAT_LEASE_LOST)
        );
    }

    #[tokio::test]
    async fn completed_chat_without_reply_still_publishes_terminal_event() {
        let f = ChatFixture::new().await;
        let turn_id = f.enqueue("empty").await;
        let turn = f.claim().await;
        f.engine
            .finalize_turn_safely(
                f.backend.as_ref(),
                &turn,
                CompleteChatTurnInput {
                    org_id: f.org.clone(),
                    session_id: f.session.clone(),
                    turn_id,
                    status: ChatTurnStatus::Completed,
                    agent_message: None,
                    error_summary: None,
                    checkpoint_ref: None,
                    mark_needs_attention: false,
                },
                ChatTurnEffects::default(),
            )
            .await;
        let events = f.events().await;
        assert_eq!(events[0].event_type, "turn_completed");
        assert_eq!(events[0].payload_json["final_text"], "");
        assert!(events[0].payload_json["model"].is_null());
    }

    #[tokio::test]
    async fn startup_recovery_wakes_queued_session_despite_org_read_error() {
        let f = ChatFixture::new().await;
        let id = f.enqueue("restart").await;
        f.backend.fail_after("get_organization", 0);
        f.engine
            .recover_stale_turns(&f.owner, &f.auth, &f.ai)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while !f.turn(&id).await.status.is_terminal() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(f.turn(&id).await.status, ChatTurnStatus::Completed);
    }

    #[tokio::test(start_paused = true)]
    async fn live_chat_claim_survives_peer_recovery_but_owner_stop_interrupts_provider() {
        let mut f = ChatFixture::new().await;
        f.engine.lease_duration = Duration::from_millis(150);
        let id = f.enqueue("live").await;
        f.provider
            .push_behavior(crate::runtime::MockTurnBehavior::WaitForControl {
                initial_events: vec![],
                partial_text: "partial".into(),
                max_wait: Duration::from_secs(60),
                new_handle: None,
            });
        let peer = ChatRuntimeEngine::new(
            HarnessProviderRegistry::new(),
            Arc::new(NoopChatWorktreeManager),
        );
        let stop = async {
            while f.provider.calls().is_empty() {
                tokio::task::yield_now().await;
            }
            let claim = f.turn(&id).await;
            assert_eq!(
                peer.recover_stale_turns(&f.owner, &f.auth, &f.ai)
                    .await
                    .unwrap(),
                0
            );
            assert_eq!(
                f.backend.renew_chat_turn_lease(&claim).await.unwrap(),
                ChatLeaseRenewal::Renewed
            );
            let res = peer
                .interrupt_turn(
                    &f.owner,
                    &f.ai,
                    Some(f.org.as_str()),
                    &f.session,
                    &id,
                    InterruptChatTurnRequest {
                        reason: Some("Stop from peer".into()),
                    },
                )
                .await
                .unwrap();
            assert!(res.interrupt_requested);
            assert_eq!(res.turn.status, ChatTurnStatus::Running);
            let pending = f.turn(&id).await;
            assert!(pending.interrupt_requested_at.is_some());
            assert_eq!(pending.interrupt_reason.as_deref(), Some("Stop from peer"));
            assert_eq!(
                f.backend
                    .request_chat_turn_interrupt(&f.org, &f.session, &id, "duplicate")
                    .await
                    .unwrap(),
                pending
            );
            f.enqueue("next").await;
            assert!(
                f.backend
                    .claim_next_queued_chat_turn(&f.org, &f.session)
                    .await
                    .unwrap()
                    .claimed
                    .is_none()
            );
            assert_eq!(
                f.backend.renew_chat_turn_lease(&claim).await.unwrap(),
                ChatLeaseRenewal::InterruptRequested("Stop from peer".into())
            );
            peer.shutdown();
            f.engine.shutdown();
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(f.drain(), stop);
        })
        .await
        .expect("owner heartbeat must interrupt the waiting provider");
        let turn = f.turn(&id).await;
        assert_eq!(turn.error_summary.as_deref(), Some("Stop from peer"));
        assert_eq!(turn.status, ChatTurnStatus::Interrupted);
        assert!(turn.agent_message_id.is_some());
        assert_eq!(
            f.events().await.last().unwrap().payload_json["partial_text"],
            "partial"
        );
        assert_eq!(f.claim().await.id.as_str(), "turn_next");
        assert_eq!(
            f.events()
                .await
                .iter()
                .filter(|e| e.event_type == "turn_interrupted")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn peer_stop_before_dispatch_and_after_orphaning_preserves_first_reason() {
        for (expired, requested) in [(false, true), (true, false), (true, true)] {
            let f = ChatFixture::new().await;
            let id = f.enqueue("stop").await;
            let claim = f.claim().await;
            if requested {
                f.backend
                    .request_chat_turn_interrupt(&f.org, &f.session, &id, "first")
                    .await
                    .unwrap();
                assert!(!f.backend.requeue_claimed_chat_turn(&claim).await.unwrap());
            }
            if expired {
                f.backend.expire_chat_lease(&f.org, &f.session).await;
                let result = f
                    .engine
                    .interrupt_turn(
                        &f.owner,
                        &f.ai,
                        Some(f.org.as_str()),
                        &f.session,
                        &id,
                        InterruptChatTurnRequest {
                            reason: Some("after expiry".into()),
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(result.turn.status, ChatTurnStatus::Interrupted);
            } else {
                f.engine
                    .execute_single_turn(
                        &f.owner,
                        &f.auth,
                        &f.ai,
                        &f.org,
                        "Test",
                        &f.session,
                        claim,
                        Arc::new(AtomicBool::new(false)),
                        Arc::new(StdMutex::new(None)),
                        None,
                    )
                    .await;
            }
            assert!(f.provider.calls().is_empty());
            let turn = f.turn(&id).await;
            assert_eq!(turn.status, ChatTurnStatus::Interrupted);
            assert_eq!(
                turn.error_summary.as_deref(),
                Some(if requested { "first" } else { "after expiry" })
            );
            assert_eq!(f.events().await.len(), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn unhealthy_storage_retries_original_reply_and_never_commits_failure() {
        let errors: [fn() -> OwnerError; 3] = [
            || OwnerError::ServiceUnavailable("temporary outage"),
            || OwnerError::Internal,
            || OwnerError::Conflict(crate::owner::backend::OWNER_ERR_TRANSIENT_DB_CONFLICT),
        ];
        for (error, failures) in errors.into_iter().flat_map(|e| [(e, 3), (e, 4)]) {
            let f = ChatFixture::new().await;
            let turn_id = f.enqueue("retry_commit").await;
            let claim = f.claim().await;
            let input = f.completion(&claim, "original");
            f.fail_commits(failures, error);
            f.engine
                .finalize_turn_safely(
                    f.backend.as_ref(),
                    &claim,
                    input.clone(),
                    ChatTurnEffects::default(),
                )
                .await;
            assert_eq!(f.commit_attempts(), vec![input.clone(); 4]);
            let turn = f.turn(&turn_id).await;
            if failures == 3 {
                assert_eq!(turn.status, ChatTurnStatus::Completed);
                assert_eq!(turn.checkpoint_ref, input.checkpoint_ref);
                assert_eq!(f.events().await[0].payload_json["final_text"], "original");
            } else {
                assert_eq!(turn.status, ChatTurnStatus::Running);
                assert!(turn.agent_message_id.is_none());
                assert!(f.events().await.is_empty());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rejected_payload_falls_back_to_a_bare_failure() {
        let f = ChatFixture::new().await;
        let turn_id = f.enqueue("rejected").await;
        let claim = f.claim().await;
        // Blank content fails validation no matter how often it is retried.
        let input = f.completion(&claim, " ");
        f.fail_commits(0, || OwnerError::Internal);
        f.engine
            .finalize_turn_safely(
                f.backend.as_ref(),
                &claim,
                input.clone(),
                ChatTurnEffects {
                    events: vec![ChatTurnEvent::DeltaText {
                        delta: "discarded".into(),
                    }],
                    ..Default::default()
                },
            )
            .await;
        let attempts = f.commit_attempts();
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[0], input);
        let turn = f.turn(&turn_id).await;
        assert_eq!(turn.status, ChatTurnStatus::Failed);
        assert_eq!(
            turn.error_summary.as_deref(),
            Some("Turn finalization failed")
        );
        assert!(turn.agent_message_id.is_none() && turn.checkpoint_ref.is_none());
        assert_eq!(f.event_types().await, ["turn_failed"]);
    }

    #[tokio::test(start_paused = true)]
    async fn pre_dispatch_renewal_retries_a_transient_error() {
        let f = ChatFixture::new().await;
        let id = f.enqueue("retry").await;
        f.backend.fail_after("renew_chat_turn_lease", 0);
        let run = f.drain();
        tokio::pin!(run);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut run)
                .await
                .is_err()
        );
        assert!(f.provider.calls().is_empty());
        f.backend.clear_failure();
        tokio::time::timeout(Duration::from_millis(100), run)
            .await
            .unwrap();
        assert_eq!(f.provider.calls().len(), 1);
        assert_eq!(f.turn(&id).await.status, ChatTurnStatus::Completed);
    }

    #[tokio::test]
    async fn shutdown_during_claim_requeues_for_restart_and_fences_old_claim() {
        let f = ChatFixture::new().await;
        let id = f.enqueue("restart").await;
        f.backend
            .shutdown_during_claim(f.engine.shutting_down.clone());
        f.drain().await;
        let queued = f.turn(&id).await;
        assert_eq!(queued.status, ChatTurnStatus::Queued);
        assert!(queued.started_at.is_none() && queued.leased_until.is_none());
        assert!(f.provider.calls().is_empty() && f.events().await.is_empty());
        let claim = f.claim().await;
        assert!(f.backend.requeue_claimed_chat_turn(&claim).await.unwrap());
        let new_claim = f.claim().await;
        assert_eq!(new_claim.claim_generation, claim.claim_generation + 1);
        let claim = AgentChatTurnRecord {
            started_at: new_claim.started_at,
            ..claim
        };
        assert!(!f.backend.requeue_claimed_chat_turn(&claim).await.unwrap());
        assert_eq!(
            f.backend.renew_chat_turn_lease(&claim).await.unwrap(),
            ChatLeaseRenewal::Lost
        );
        assert_eq!(
            f.backend.renew_chat_turn_lease(&new_claim).await.unwrap(),
            ChatLeaseRenewal::Renewed
        );
    }

    #[tokio::test]
    async fn checkpoint_rollback_clears_persisted_provider_handle() {
        let mut f = ChatFixture::new().await;
        let root = tempfile::tempdir().unwrap();
        let checkpoint = GitChatWorktreeManager::checkpoint_ref_name(&f.session, 1);
        let wt = init_checkout(root.path(), &[&checkpoint]);
        f.engine.worktrees = Arc::new(GitChatWorktreeManager::new(ChatWorktreeConfig::new(
            root.path().into(),
        )));
        f.backend
            .set_chat_session_worktree_path(&f.org, &f.session, wt.to_str().unwrap())
            .await
            .unwrap();
        let id = f.enqueue("restore").await;
        f.claim().await;
        f.backend
            .complete_chat_turn(&CompleteChatTurnInput {
                org_id: f.org.clone(),
                session_id: f.session.clone(),
                turn_id: id.clone(),
                status: ChatTurnStatus::Completed,
                checkpoint_ref: Some(checkpoint),
                error_summary: None,
                mark_needs_attention: false,
                agent_message: None,
            })
            .await
            .unwrap();
        f.backend
            .upsert_chat_runtime_handle(&AgentChatRuntimeHandleRecord {
                org_id: f.org.clone(),
                session_id: f.session.clone(),
                runtime_kind: RuntimeKind::Codex,
                handle_json: json!({"thread": "old"}),
                updated_at: Utc::now(),
            })
            .await
            .unwrap();
        f.engine
            .rollback_checkpoint(&f.owner, Some(f.org.as_str()), &f.session, &id)
            .await
            .unwrap();
        assert!(
            f.backend
                .get_chat_runtime_handle(&f.org, &f.session)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn same_replica_stop_durably_fences_completion_and_requeue() {
        // The Stop can land while the turn runs here, or while its claim is still in flight.
        for claiming in [false, true] {
            let f = ChatFixture::new().await;
            let id = f.enqueue("stop").await;
            let claim = f.claim().await;
            if claiming {
                let mut active = f.engine.active_turns.lock().unwrap();
                active.claiming_sessions.insert(f.key());
            } else {
                f.activate(&claim);
            }
            for reason in ["first", "second"] {
                let stopped = f.stop(&id, reason).await.unwrap();
                assert!(stopped.interrupt_requested);
                assert_eq!(stopped.turn.status, ChatTurnStatus::Running);
            }
            let stored = f.turn(&id).await;
            assert!(stored.interrupt_requested_at.is_some());
            assert_eq!(stored.interrupt_reason.as_deref(), Some("first"));

            assert!(!f.backend.requeue_claimed_chat_turn(&claim).await.unwrap());
            let ((_, turn, reply, event), _) = f
                .backend
                .complete_chat_turn_with_effects(
                    &f.completion(&claim, "late"),
                    false,
                    Some(claim.claim_generation),
                    &ChatTurnEffects::default(),
                )
                .await
                .unwrap();
            assert_eq!(turn.status, ChatTurnStatus::Interrupted);
            assert!(reply.is_none() && turn.checkpoint_ref.is_none());
            assert_eq!(event.payload_json["reason"], "first");
        }
    }

    #[tokio::test]
    async fn handoff_stop_is_acknowledged_only_after_it_is_stored() {
        // Each race requeues the turn under one attempt and claims it again before the
        // queued cancellation, so that attempt stores nothing.
        for (races, storage_fails, stored) in [
            (1, false, true),
            (2, false, true),
            (3, false, false),
            (1, true, false),
        ] {
            let f = ChatFixture::new().await;
            let id = f.enqueue("race").await;
            f.claim().await;
            f.engine
                .active_turns
                .lock()
                .unwrap()
                .claiming_sessions
                .insert(f.key());
            f.backend.requeue_races.store(races, Ordering::SeqCst);
            if storage_fails {
                f.backend.fail_after("request_chat_turn_interrupt", 1);
            }

            let result = f.stop(&id, "stop").await;
            assert_eq!(f.backend.requeue_races.load(Ordering::SeqCst), 0);
            let turn = f.turn(&id).await;
            assert_eq!(turn.status, ChatTurnStatus::Running);
            assert_eq!(turn.interrupt_requested_at.is_some(), stored);
            let pending: Vec<_> = {
                let active = f.engine.active_turns.lock().unwrap();
                active.pending_interrupts.values().cloned().collect()
            };
            if stored {
                assert!(result.unwrap().interrupt_requested);
                assert_eq!(turn.interrupt_reason.as_deref(), Some("stop"));
                assert_eq!(pending, ["stop"]);
            } else {
                match result {
                    Err(OwnerError::Internal) => assert!(storage_fails),
                    Err(OwnerError::Conflict(crate::owner::backend::CHAT_TURN_NOT_RUNNING)) => {
                        assert!(!storage_fails)
                    }
                    other => panic!("unstored Stop must fail: {other:?}"),
                }
                assert!(pending.is_empty());
                // Nothing is left behind, so the owner can simply repeat the Stop.
                f.backend.clear_failure();
                assert!(f.stop(&id, "again").await.unwrap().interrupt_requested);
                assert_eq!(f.turn(&id).await.interrupt_reason.as_deref(), Some("again"));
            }
        }
    }

    #[tokio::test]
    async fn pending_stop_is_persisted_when_the_claim_registers() {
        for shutdown in [false, true] {
            let f = ChatFixture::new().await;
            let id = f.enqueue("handoff").await;
            f.engine
                .active_turns
                .lock()
                .unwrap()
                .pending_interrupts
                .insert(
                    (f.org.clone(), f.session.clone(), id.clone()),
                    "stop".into(),
                );
            if shutdown {
                f.backend
                    .shutdown_during_claim(f.engine.shutting_down.clone());
            }
            f.drain().await;
            let turn = f.turn(&id).await;
            assert_eq!(turn.status, ChatTurnStatus::Interrupted);
            assert!(turn.interrupt_requested_at.is_some());
            assert_eq!(turn.interrupt_reason.as_deref(), Some("stop"));
            assert_eq!(turn.error_summary.as_deref(), Some("stop"));
            assert!(f.provider.calls().is_empty());
        }
    }

    #[tokio::test]
    async fn stop_cancels_a_turn_requeued_under_it_and_accepts_a_finished_one() {
        for (active, closed_as) in [
            (false, ChatTurnStatus::Queued),
            (true, ChatTurnStatus::Queued),
            (false, ChatTurnStatus::Completed),
            (true, ChatTurnStatus::Completed),
        ] {
            let f = ChatFixture::new().await;
            let id = f.enqueue("race").await;
            let claim = f.claim().await;
            if active {
                f.activate(&claim);
            }
            let mut stream = f.engine.subscribe_session(&f.org, &f.session);
            // The turn was running when the Stop was routed.
            *f.backend.close_before_interrupt.lock().unwrap() = Some(closed_as);
            let result = f.stop(&id, "stop").await;
            if closed_as == ChatTurnStatus::Queued {
                let stopped = result.unwrap().turn;
                assert_eq!(stopped.status, ChatTurnStatus::Interrupted);
                assert_eq!(f.turn(&id).await.error_summary.as_deref(), Some("stop"));
                assert_eq!(f.event_types().await, ["turn_interrupted"]);
                assert_eq!(
                    stream.rx.as_mut().unwrap().try_recv().unwrap().event_type,
                    "turn_interrupted"
                );
                assert!(
                    f.backend
                        .claim_next_queued_chat_turn(&f.org, &f.session)
                        .await
                        .unwrap()
                        .claimed
                        .is_none()
                );
            } else {
                if active {
                    assert_eq!(result.unwrap().turn.status, ChatTurnStatus::Completed);
                } else {
                    assert!(matches!(
                        result,
                        Err(OwnerError::Conflict(
                            crate::owner::backend::CHAT_TURN_NOT_RUNNING
                        ))
                    ));
                }
                assert!(f.events().await.is_empty());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rejected_interrupt_is_delivered_by_a_second_stop_or_the_heartbeat() {
        for explicit in [false, true] {
            let mut f = ChatFixture::new().await;
            let provider = ScriptedProvider::new(&f, 1, || {});
            f.engine = f
                .engine
                .with_provider(provider.clone())
                .with_heartbeat_interval(Duration::from_secs(if explicit { 30 } else { 1 }));
            f.provider.push_behavior(wait_for_control());
            let id = f.enqueue("stop").await;
            let stop = async {
                while f.provider.calls().is_empty() {
                    tokio::task::yield_now().await;
                }
                f.stop(&id, "first").await.unwrap();
                assert_eq!(f.turn(&id).await.status, ChatTurnStatus::Running);
                if explicit {
                    f.stop(&id, "second").await.unwrap();
                }
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(f.drain(), stop);
            })
            .await
            .expect("the rejected interrupt must be delivered again");
            let turn = f.turn(&id).await;
            assert_eq!(turn.status, ChatTurnStatus::Interrupted);
            assert_eq!(turn.error_summary.as_deref(), Some("first"));
            assert_eq!(*provider.interrupts.lock().unwrap(), ["first", "first"]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn heartbeat_repeats_an_interrupt_only_until_it_is_acknowledged() {
        let mut f = ChatFixture::new().await;
        let provider = ScriptedProvider::new(&f, 2, || {});
        f.engine = f.engine.with_provider(provider.clone());
        let id = f.enqueue("stop").await;
        let claim = f.claim().await;
        f.activate(&claim);
        f.backend
            .request_chat_turn_interrupt(&f.org, &f.session, &id, "peer stop")
            .await
            .unwrap();
        // Twelve heartbeats while the provider winds down.
        let heartbeat =
            f.engine
                .maintain_chat_lease(f.backend.as_ref(), &claim, tokio::time::Instant::now());
        assert!(
            tokio::time::timeout(Duration::from_secs(61), heartbeat)
                .await
                .is_err()
        );
        assert_eq!(*provider.interrupts.lock().unwrap(), ["peer stop"; 3]);
    }

    #[tokio::test]
    async fn shutdown_during_an_expired_handle_attempt_does_not_dispatch_again() {
        let mut f = ChatFixture::new().await;
        let shutting_down = f.engine.shutting_down.clone();
        let provider = ScriptedProvider::new(&f, 0, move || {
            shutting_down.store(true, Ordering::SeqCst);
        });
        f.engine = f.engine.with_provider(provider);
        f.backend
            .upsert_chat_runtime_handle(&AgentChatRuntimeHandleRecord {
                org_id: f.org.clone(),
                session_id: f.session.clone(),
                runtime_kind: RuntimeKind::Codex,
                handle_json: json!({"thread": "expired"}),
                updated_at: Utc::now(),
            })
            .await
            .unwrap();
        f.provider
            .push_behavior(crate::runtime::MockTurnBehavior::ExpireHandleOnce {
                reason: "expired".into(),
            });
        let id = f.enqueue("expired").await;
        f.drain().await;
        assert_eq!(f.provider.calls().len(), 1);
        let turn = f.turn(&id).await;
        assert_eq!(turn.status, ChatTurnStatus::Interrupted);
        assert_eq!(
            turn.error_summary.as_deref(),
            Some("Interrupted by server shutdown")
        );
        // The next turn must not present the expired handle again.
        assert!(
            f.backend
                .get_chat_runtime_handle(&f.org, &f.session)
                .await
                .unwrap()
                .is_none()
        );
    }

    async fn use_product_session(f: &mut ChatFixture) -> dispatch_core::ProductId {
        let product = dispatch_core::ProductId::new("prod_chat").unwrap();
        f.backend
            .seed_product(
                dispatch_core::Product::new(
                    product.clone(),
                    f.org.clone(),
                    "Chat",
                    "chat",
                    "",
                    dispatch_core::ProductStatus::Active,
                )
                .unwrap(),
            )
            .await;
        f.backend
            .seed_product_policy(dispatch_core::ProductPolicy::new(
                f.org.clone(),
                product.clone(),
                dispatch_core::PolicyScope::new(
                    [RepoIdentifier::parse("example/app").unwrap()],
                    [],
                    [ActionType::RunTests, ActionType::OpenPullRequest],
                )
                .unwrap(),
            ))
            .await;
        f.session = ChatSessionId::new("chat_product").unwrap();
        f.backend
            .create_chat_session(&NewChatSessionInput {
                id: f.session.clone(),
                org_id: f.org.clone(),
                agent_id: AgentId::new("agent_orphan").unwrap(),
                scope_kind: ChatScopeKind::Product,
                product_id: Some(product.clone()),
                project_id: None,
                ticket_id: None,
                title: "Product chat".into(),
                pinned: false,
                repository: Some("example/app".into()),
                base_ref: None,
                autonomy_override: None,
            })
            .await
            .unwrap();
        product
    }

    #[tokio::test]
    async fn stopped_provider_checkpoints_partial_edits_but_an_undispatched_turn_does_not() {
        let mut f = ChatFixture::new().await;
        use_product_session(&mut f).await;
        let root = tempfile::tempdir().unwrap();
        let wt = init_checkout(root.path(), &[]);
        let edited = wt.join("partial.txt");
        let edit = edited.clone();
        let provider = ScriptedProvider::new(&f, 0, move || {
            std::fs::write(&edit, "partial edit").unwrap();
        });
        f.engine = f
            .engine
            .with_provider(provider)
            .with_worktree_manager(Arc::new(GitChatWorktreeManager::new(
                ChatWorktreeConfig::new(root.path().into()),
            )));
        f.backend
            .set_chat_session_worktree_path(&f.org, &f.session, wt.to_str().unwrap())
            .await
            .unwrap();
        f.provider.push_behavior(wait_for_control());
        let id = f.enqueue("edit").await;
        let stop = async {
            while f.provider.calls().is_empty() {
                tokio::task::yield_now().await;
            }
            f.stop(&id, "stop").await.unwrap();
        };
        tokio::join!(f.drain(), stop);
        let turn = f.turn(&id).await;
        assert_eq!(turn.status, ChatTurnStatus::Interrupted);
        assert_eq!(
            turn.checkpoint_ref,
            Some(GitChatWorktreeManager::checkpoint_ref_name(&f.session, 1))
        );
        let events = f.event_types().await;
        assert_eq!(
            events[events.len() - 2..],
            ["checkpoint_created", "turn_interrupted"]
        );

        // Nothing ran, so there are no partial edits to capture.
        let skipped = f.enqueue("skipped").await;
        f.engine
            .active_turns
            .lock()
            .unwrap()
            .pending_interrupts
            .insert(
                (f.org.clone(), f.session.clone(), skipped.clone()),
                "stop".into(),
            );
        f.drain().await;
        let skipped = f.turn(&skipped).await;
        assert_eq!(skipped.status, ChatTurnStatus::Interrupted);
        assert!(skipped.checkpoint_ref.is_none());

        std::fs::write(&edited, "overwritten").unwrap();
        f.engine
            .rollback_checkpoint(&f.owner, Some(f.org.as_str()), &f.session, &id)
            .await
            .unwrap();
        assert_eq!(std::fs::read_to_string(edited).unwrap(), "partial edit");
    }

    #[tokio::test]
    async fn finished_result_survives_shutdown_but_not_a_stop_that_storage_rejected() {
        for shutdown in [false, true] {
            let mut f = ChatFixture::new().await;
            use_product_session(&mut f).await;
            let root = tempfile::tempdir().unwrap();
            let wt = init_checkout(root.path(), &[]);
            // The provider rejects the interrupt and runs to completion.
            let provider = ScriptedProvider::new(&f, 1, || {});
            f.engine = f
                .engine
                .with_provider(provider)
                .with_worktree_manager(Arc::new(GitChatWorktreeManager::new(
                    ChatWorktreeConfig::new(root.path().into()),
                )));
            f.backend
                .set_chat_session_worktree_path(&f.org, &f.session, wt.to_str().unwrap())
                .await
                .unwrap();
            f.provider
                .push_behavior(crate::runtime::MockTurnBehavior::WaitForControl {
                    initial_events: vec![],
                    partial_text: "reply".into(),
                    max_wait: Duration::from_secs(60),
                    new_handle: Some(json!({"thread": "finished"})),
                });
            let id = f.enqueue("finish").await;
            let finish = async {
                while f.provider.calls().is_empty() {
                    tokio::task::yield_now().await;
                }
                if shutdown {
                    f.engine.shutdown();
                } else {
                    f.backend.fail_after("request_chat_turn_interrupt", 0);
                    assert!(matches!(
                        f.stop(&id, "stop").await,
                        Err(OwnerError::Internal)
                    ));
                }
                f.provider
                    .steer_turn(&f.session, &id, "finish")
                    .await
                    .unwrap();
            };
            tokio::join!(f.drain(), finish);

            let turn = f.turn(&id).await;
            assert!(turn.interrupt_requested_at.is_none());
            let handle = f
                .backend
                .get_chat_runtime_handle(&f.org, &f.session)
                .await
                .unwrap();
            if shutdown {
                assert_eq!(turn.status, ChatTurnStatus::Completed);
            } else {
                assert_eq!(turn.status, ChatTurnStatus::Interrupted);
                assert_eq!(turn.error_summary.as_deref(), Some("stop"));
            }
            assert_eq!(turn.agent_message_id.is_some(), shutdown);
            assert_eq!(handle.is_some(), shutdown);
            // Neither case may touch the worktree.
            assert!(turn.checkpoint_ref.is_none());
            let refs = std::process::Command::new("git")
                .current_dir(&wt)
                .args(["for-each-ref", "refs/dispatch/checkpoints"])
                .output()
                .unwrap();
            assert!(refs.status.success() && refs.stdout.is_empty());
        }
    }

    #[tokio::test]
    async fn fallback_reply_that_finishes_after_a_stop_is_discarded() {
        let mut f = ChatFixture::new().await;
        f.engine = ChatRuntimeEngine::new(
            HarnessProviderRegistry::new(),
            Arc::new(NoopChatWorktreeManager),
        );
        let active_turns = Arc::clone(&f.engine.active_turns);
        let key = f.key();
        let harness = crate::owner::ai::MockWorkspaceAiHarness::new(move |_| {
            assert!(active_turns.lock().unwrap().turns[&key].request_interrupt("stop"));
            Ok(crate::owner::ai::WorkspaceAiPromptResponse {
                reply: "finished reply".into(),
                model: None,
            })
        });
        f.ai = WorkspaceAiService::new(Arc::new(harness), 1, Duration::from_secs(5));
        let id = f.enqueue("fallback").await;
        f.drain().await;
        let turn = f.turn(&id).await;
        assert_eq!(turn.status, ChatTurnStatus::Interrupted);
        assert_eq!(turn.error_summary.as_deref(), Some("stop"));
        assert!(turn.agent_message_id.is_none());
        assert_eq!(f.event_types().await, ["turn_started", "turn_interrupted"]);
    }

    #[tokio::test]
    async fn approval_resolution_commits_before_waking_a_fast_exiting_turn() {
        #[derive(Clone, Copy, PartialEq)]
        enum Case {
            Delivered,
            RequestDropped,
            AppendFails,
        }
        for case in [Case::Delivered, Case::RequestDropped, Case::AppendFails] {
            let mut f = ChatFixture::new().await;
            let product = use_product_session(&mut f).await;
            f.enqueue("approve").await;
            let claim = f.claim().await;
            let card = DecisionCard::new(
                DecisionCardId::new("card_live").unwrap(),
                f.org.clone(),
                product,
                "Run tests?",
                DecisionCardKind::PlanActionApproval {
                    summary: "Run tests".into(),
                    action: ActionType::RunTests,
                    target_environment: None,
                    repository: Some(RepoIdentifier::parse("example/app").unwrap()),
                },
            )
            .unwrap();
            f.backend
                .create_decision_card_with_metadata(
                    &card,
                    &json!({"chat_approval": {
                        "session_id": f.session,
                        "turn_id": claim.id,
                        "live_pause": true,
                    }}),
                )
                .await
                .unwrap();
            f.backend
                .append_chat_event(&AppendChatEventInput {
                    org_id: f.org.clone(),
                    session_id: f.session.clone(),
                    turn_id: Some(claim.id.clone()),
                    event_type: "approval_requested".into(),
                    payload_json: json!({}),
                    mark_needs_attention: true,
                })
                .await
                .unwrap();
            let read = f
                .backend
                .mark_chat_session_read(&f.org, &f.session, None)
                .await
                .unwrap()
                .unwrap();
            assert!(read.needs_attention, "the pending card needs the owner");
            let record = f
                .backend
                .resolve_decision_card_atomic(
                    &f.org,
                    card.id(),
                    &ResolveDecisionCardInput {
                        action: InboxResolutionAction::Accept,
                        selected_option: None,
                        note: None,
                        terminal_outcome: None,
                        operator_id: "owner".into(),
                    },
                )
                .await
                .unwrap()
                .record;

            let (waiter, decision) = oneshot::channel();
            f.engine
                .pending_approvals
                .lock()
                .unwrap()
                .insert((f.org.clone(), card.id().clone()), waiter);
            // The paused provider finishes the turn as soon as it learns the decision.
            let turn = tokio::spawn({
                let backend = f.backend.clone();
                let (org, session) = f.key();
                let input = f.completion(&claim, "done");
                async move {
                    let decision = decision.await.expect("the decision must arrive");
                    let woken = backend.get_chat_session(&org, &session).await.unwrap();
                    backend.complete_chat_turn(&input).await.unwrap();
                    (decision.is_approved(), woken.unwrap().needs_attention)
                }
            });
            let (entered, appending) = oneshot::channel();
            let (release, gate) = oneshot::channel();
            *f.engine
                .test_pause_session_approval_resolve_append
                .lock()
                .unwrap() = Some((entered, gate));
            let request = tokio::spawn({
                let (engine, owner) = (f.engine.clone(), f.owner.clone());
                async move { engine.on_decision_card_resolved(&owner, &record).await }
            });
            appending.await.unwrap();
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
            assert!(!turn.is_finished(), "woken before the event was persisted");
            match case {
                Case::Delivered => {}
                Case::RequestDropped => request.abort(),
                Case::AppendFails => f.backend.fail_after("append_chat_event", 0),
            }
            release.send(()).unwrap();
            let (approved, needs_attention) = turn.await.unwrap();
            assert!(approved);
            if case == Case::AppendFails {
                assert_eq!(
                    f.event_types().await,
                    ["approval_requested", "turn_completed"]
                );
            } else {
                assert!(!needs_attention);
                assert_eq!(
                    f.event_types().await,
                    ["approval_requested", "approval_resolved", "turn_completed"]
                );
            }
        }
    }

    #[tokio::test]
    async fn drain_loop_claimed_none_finalizes_leftover_orphaned_pending_interrupts() {
        let (backend, org_id, session_id) = seeded_chat().await;
        // Seed an orphaned DB-`running` turn so `claim_next_queued_chat_turn` returns `claimed: None`.
        let orphan_turn_id = ChatTurnId::new("turn_orphan_running").unwrap();
        backend
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id: orphan_turn_id.clone(),
                owner_message_id: ChatMessageId::new("cmsg_orphan_1").unwrap(),
                org_id: org_id.clone(),
                session_id: session_id.clone(),
                mode: ChatTurnMode::Send,
                initial_status: ChatTurnStatus::Running,
                content: "Orphaned running turn".into(),
            })
            .await
            .unwrap();

        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(backend.clone(), Arc::clone(&cfg));
        let auth = AuthService::in_memory(cfg);
        let ai_service = WorkspaceAiService::unconfigured();

        let engine = ChatRuntimeEngine::new(
            HarnessProviderRegistry::default_unconfigured(),
            Arc::new(NoopChatWorktreeManager),
        );

        // Simulate the exact race where `interrupt_turn` arrived while `claiming_sessions` held
        // `(org_id, session_id)`, recording a pending interrupt for the orphaned running turn, and
        // then `run_session_drain_loop` runs and receives `claimed: None`.
        let key = (org_id.clone(), session_id.clone());
        {
            let mut st = engine
                .active_turns
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            st.claiming_sessions.insert(key.clone());
        }

        let interrupt_resp = engine
            .interrupt_turn(
                &owner,
                &ai_service,
                Some(org_id.as_str()),
                &session_id,
                &orphan_turn_id,
                InterruptChatTurnRequest {
                    reason: Some("owner cleared orphan during claim".into()),
                },
            )
            .await
            .expect("interrupt during claiming handoff must succeed");
        assert!(interrupt_resp.interrupt_requested);
        // Turn is still `running` in DB immediately after `DrainingHandoff`, and pending_interrupts holds it.
        assert_eq!(
            backend
                .get_chat_turn(&org_id, &session_id, &orphan_turn_id)
                .await
                .unwrap()
                .unwrap()
                .status,
            ChatTurnStatus::Running
        );

        // Now run `run_session_drain_loop`: `claim_next_queued_chat_turn` sees the running turn and
        // returns `claimed: None`; the drain loop MUST drain `pending_interrupts` and finalize the
        // orphaned running turn as `Interrupted` with a durable `turn_interrupted` event.
        {
            let mut slots = engine
                .session_slots
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            slots.insert(key, SessionSlotKind::Draining);
        }
        engine
            .clone()
            .run_session_drain_loop(
                owner,
                auth,
                ai_service,
                org_id.clone(),
                "Orphan Test Org".into(),
                session_id.clone(),
            )
            .await;

        let finalized = backend
            .get_chat_turn(&org_id, &session_id, &orphan_turn_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            finalized.status,
            ChatTurnStatus::Interrupted,
            "claimed: None branch must finalize orphaned pending_interrupt turn as Interrupted"
        );
        assert_eq!(
            finalized.error_summary.as_deref(),
            Some("owner cleared orphan during claim")
        );

        let events = backend
            .list_chat_events_since(&org_id, &session_id, 0)
            .await
            .unwrap();
        assert!(
            events.iter().any(|e| {
                e.turn_id.as_ref() == Some(&orphan_turn_id) && e.event_type == "turn_interrupted"
            }),
            "finalized orphan interrupt must append a durable turn_interrupted event"
        );
    }

    #[test]
    fn cancel_decision_card_result_distinguishes_already_resolved_from_transient_conflict() {
        assert_eq!(
            map_cancel_decision_card_result(Ok(())),
            CancelApprovalOutcome::Cancelled
        );
        assert_eq!(
            map_cancel_decision_card_result(Err(OwnerError::Conflict(
                DECISION_CARD_ALREADY_RESOLVED_ERR
            ))),
            CancelApprovalOutcome::AlreadyResolved
        );
        assert_eq!(
            map_cancel_decision_card_result(Err(OwnerError::Conflict(
                "transient database conflict, please retry"
            ))),
            CancelApprovalOutcome::Failed
        );
        assert_eq!(
            map_cancel_decision_card_result(Err(OwnerError::Internal)),
            CancelApprovalOutcome::Failed
        );
    }

    #[test]
    fn build_compaction_summary_preserves_first_owner_and_newest_compacted_message() {
        let org_id = OrgId::new("org_cmp_sum").unwrap();
        let session_id = ChatSessionId::new("chat_cmp_sum").unwrap();
        let now = Utc::now();
        let msgs: Vec<crate::owner::backend::AgentChatMessageRecord> = (1..=12i64)
            .map(|seq| crate::owner::backend::AgentChatMessageRecord {
                id: ChatMessageId::new(format!("cmsg_sum_{seq}")).unwrap(),
                org_id: org_id.clone(),
                session_id: session_id.clone(),
                seq,
                role: if seq % 2 == 1 {
                    ChatMessageRole::Owner
                } else {
                    ChatMessageRole::Agent
                },
                content: format!("Compacted exchange message number {seq}"),
                model: None,
                status: ChatMessageStatus::Completed,
                created_at: now,
            })
            .collect();

        let summary = build_compaction_summary(&msgs, 4, Some(12));
        assert!(
            summary.contains("(#1): Compacted exchange message number 1"),
            "first owner message must be anchored: {summary}"
        );
        assert!(
            summary.contains("(#12): Compacted exchange message number 12"),
            "newest compacted message must never be dropped: {summary}"
        );
        assert!(
            summary.contains("(#11): Compacted exchange message number 11"),
            "recent compacted messages right before retained window must be kept: {summary}"
        );
    }

    #[tokio::test]
    async fn per_host_concurrency_limit_serializes_agents_fifo_and_surfaces_live_counts() {
        use crate::auth::SecretCipher;
        use crate::hosts::{HostService, UpdateHostRequest};
        use crate::owner::backend::NewChatSessionInput;
        use crate::runtime::{
            HarnessCapabilities, HarnessProviderDescriptor, ManagedCodexConfig,
            ManagedCodexTransport, ProviderAuthManager, ProviderCliTransport,
        };
        use dispatch_core::{
            Agent, AgentId, ChatScopeKind, HostId, Organization, ServerConfig, Team, TeamId,
        };

        struct GatedMockProvider {
            entered_tx: tokio::sync::mpsc::UnboundedSender<AgentId>,
            release_notify: Arc<Notify>,
        }

        #[async_trait::async_trait]
        impl HarnessProvider for GatedMockProvider {
            fn runtime_kind(&self) -> RuntimeKind {
                RuntimeKind::Codex
            }

            fn descriptor(&self) -> HarnessProviderDescriptor {
                HarnessProviderDescriptor {
                    runtime_kind: RuntimeKind::Codex,
                    provider_id: "codex-gated-mock".to_string(),
                    display_name: "Codex Gated Mock".to_string(),
                    configured: true,
                    models: vec!["gpt-5.3-codex".to_string()],
                    capabilities: HarnessCapabilities {
                        supports_streaming: true,
                        supports_session_resume: false,
                        supports_steer: false,
                        supports_interrupt: true,
                        supports_mcp: false,
                        supports_worktree_edits: false,
                        supports_native_compact: false,
                    },
                }
            }

            async fn run_turn(
                &self,
                req: ChatProviderTurnRequest,
                event_tx: mpsc::Sender<ChatTurnEvent>,
            ) -> Result<crate::runtime::ChatProviderTurnOutput, ChatProviderError> {
                let _ = event_tx
                    .send(ChatTurnEvent::TurnStarted {
                        runtime_kind: RuntimeKind::Codex,
                        model: Some("gpt-5.3-codex".to_string()),
                        resumed_session: false,
                    })
                    .await;
                let _ = self.entered_tx.send(req.agent_id.clone());
                self.release_notify.notified().await;
                let reply = format!("completed for {}", req.agent_id);
                let _ = event_tx
                    .send(ChatTurnEvent::DeltaText {
                        delta: reply.clone(),
                    })
                    .await;
                Ok(crate::runtime::ChatProviderTurnOutput {
                    new_handle: None,
                    final_text: Some(reply),
                    model: Some("gpt-5.3-codex".to_string()),
                    interrupted: false,
                })
            }

            async fn steer_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _guidance: &str,
            ) -> Result<(), ChatProviderError> {
                Err(ChatProviderError::UnsupportedCapability("steer"))
            }

            async fn interrupt_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _reason: &str,
            ) -> Result<(), ChatProviderError> {
                Ok(())
            }
        }

        struct NoopCliTransport;
        #[async_trait::async_trait]
        impl ProviderCliTransport for NoopCliTransport {
            fn binary_exists(&self, _binary: &str) -> bool {
                false
            }
            async fn run_command(
                &self,
                _spec: crate::runtime::CliCommandSpec,
            ) -> Result<crate::runtime::CliCommandOutput, crate::runtime::ProviderAuthError>
            {
                Err(crate::runtime::ProviderAuthError::BinaryNotFound(
                    "noop".into(),
                ))
            }
            async fn spawn_login(
                &self,
                _spec: crate::runtime::CliLoginSpec,
            ) -> Result<
                Box<dyn crate::runtime::ProviderAuthProcess>,
                crate::runtime::ProviderAuthError,
            > {
                Err(crate::runtime::ProviderAuthError::BinaryNotFound(
                    "noop".into(),
                ))
            }
        }

        struct NoopCodexTransport;
        #[async_trait::async_trait]
        impl ManagedCodexTransport for NoopCodexTransport {
            async fn spawn(
                &self,
                _config: &ManagedCodexConfig,
            ) -> Result<Box<dyn crate::runtime::ManagedCodexProcess>, ChatProviderError>
            {
                Err(ChatProviderError::Unconfigured)
            }
        }

        let org_id = OrgId::new("org_host_conc").unwrap();
        let team_id = TeamId::new("team_host_conc").unwrap();
        let agent_1_id = AgentId::new("agent_conc_1").unwrap();
        let agent_2_id = AgentId::new("agent_conc_2").unwrap();

        let backend = Arc::new(crate::owner::InMemoryOwnerBackend::new());
        backend
            .seed_organization(Organization::new(org_id.clone(), "Conc Org", "conc-org").unwrap())
            .await
            .unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
            .await
            .unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_1_id.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    "Agent One",
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_2_id.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    "Agent Two",
                    "Reviewer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(backend.clone(), Arc::clone(&cfg));
        let auth = AuthService::in_memory(cfg);
        let ai_service = WorkspaceAiService::unconfigured();

        let tmp = tempfile::tempdir().unwrap();
        let hosts = HostService::new(
            SecretCipher::generate_ephemeral().unwrap(),
            Arc::new(ProviderAuthManager::with_transport(
                Arc::new(NoopCliTransport),
                Duration::from_secs(60),
            )),
            Arc::new(NoopCodexTransport),
            tmp.path().to_path_buf(),
            "dispatch-mcp".to_string(),
        );

        // Configure Local Host concurrency limit = 1.
        let updated_local = hosts
            .update_host(
                &owner,
                Some(org_id.as_str()),
                &HostId::local(),
                UpdateHostRequest {
                    name: None,
                    max_concurrent_runs: Some(1),
                    clear_max_concurrent_runs: None,
                },
            )
            .await
            .expect("setting max_concurrent_runs=1 on host_local must succeed");
        assert_eq!(updated_local.max_concurrent_runs, Some(1));

        let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
        let release_notify = Arc::new(Notify::new());
        let provider: Arc<dyn HarnessProvider> = Arc::new(GatedMockProvider {
            entered_tx,
            release_notify: Arc::clone(&release_notify),
        });
        let engine = ChatRuntimeEngine::new(
            HarnessProviderRegistry::default_unconfigured(),
            Arc::new(NoopChatWorktreeManager),
        )
        .with_provider(provider)
        .with_host_service(hosts.clone());

        let sess1 = ChatSessionId::new("chat_conc_1").unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sess1.clone(),
                org_id: org_id.clone(),
                agent_id: agent_1_id.clone(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                title: "Agent 1 Session".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: Some(ChatAutonomyMode::PlanReadOnly),
            })
            .await
            .unwrap();
        let sess2 = ChatSessionId::new("chat_conc_2").unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sess2.clone(),
                org_id: org_id.clone(),
                agent_id: agent_2_id.clone(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                title: "Agent 2 Session".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: Some(ChatAutonomyMode::PlanReadOnly),
            })
            .await
            .unwrap();

        // Enqueue Agent 1's turn and wait until it is actively running inside the provider.
        let turn1 = engine
            .submit_turn(
                &owner,
                &auth,
                &ai_service,
                Some(org_id.as_str()),
                &sess1,
                CreateChatTurnRequest {
                    content: "Run agent 1".into(),
                    mode: ChatTurnMode::Send,
                },
            )
            .await
            .unwrap()
            .turn
            .id;
        let first_entered = tokio::time::timeout(Duration::from_secs(3), entered_rx.recv())
            .await
            .expect("agent 1 must start promptly")
            .unwrap();
        assert_eq!(first_entered, agent_1_id);

        // Enqueue Agent 2's turn on the same host (limit = 1): it MUST remain queued in DB!
        let turn2 = engine
            .submit_turn(
                &owner,
                &auth,
                &ai_service,
                Some(org_id.as_str()),
                &sess2,
                CreateChatTurnRequest {
                    content: "Run agent 2".into(),
                    mode: ChatTurnMode::Send,
                },
            )
            .await
            .unwrap()
            .turn
            .id;

        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let snap = hosts.scheduler().snapshot(&org_id, &HostId::local());
                if snap.active_runs == 1 && snap.queued_runs == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("agent 2 must queue behind agent 1 on host_local");

        assert!(
            entered_rx.try_recv().is_err(),
            "agent 2 must not start while agent 1 holds the only host slot"
        );
        let turn2_rec = backend
            .get_chat_turn(&org_id, &sess2, &turn2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            turn2_rec.status,
            ChatTurnStatus::Queued,
            "waiting turn must remain honestly queued in DB"
        );

        let listed = hosts
            .list_hosts(&owner, Some(org_id.as_str()))
            .await
            .unwrap();
        let local_item = listed
            .hosts
            .iter()
            .find(|h| h.id.is_local())
            .expect("host_local listed");
        assert_eq!(local_item.max_concurrent_runs, Some(1));
        assert_eq!(local_item.active_runs, 1);
        assert_eq!(local_item.queued_runs, 1);

        // Release Agent 1 -> Agent 2 automatically flows through FIFO!
        release_notify.notify_one();
        let second_entered = tokio::time::timeout(Duration::from_secs(3), entered_rx.recv())
            .await
            .expect("agent 2 must start as soon as agent 1 finishes")
            .unwrap();
        assert_eq!(second_entered, agent_2_id);

        // Release Agent 2 and verify both turns complete cleanly and counts return to 0.
        release_notify.notify_one();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let t1 = backend
                    .get_chat_turn(&org_id, &sess1, &turn1)
                    .await
                    .unwrap()
                    .unwrap();
                let t2 = backend
                    .get_chat_turn(&org_id, &sess2, &turn2)
                    .await
                    .unwrap()
                    .unwrap();
                let snap = hosts.scheduler().snapshot(&org_id, &HostId::local());
                if t1.status == ChatTurnStatus::Completed
                    && t2.status == ChatTurnStatus::Completed
                    && snap.active_runs == 0
                    && snap.queued_runs == 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("both turns must complete and release host slots");

        // Verify a `Paused` agent ALSO obeys `max_concurrent_runs = 1` and cannot bypass the slot!
        backend
            .mutate_agent_config(
                &org_id,
                &agent_2_id,
                &crate::owner::backend::AgentConfigMutation {
                    status: Some(AgentStatus::Paused),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let _turn1_b = engine
            .submit_turn(
                &owner,
                &auth,
                &ai_service,
                Some(org_id.as_str()),
                &sess1,
                CreateChatTurnRequest {
                    content: "Hold slot while paused agent queues".into(),
                    mode: ChatTurnMode::Send,
                },
            )
            .await
            .unwrap()
            .turn
            .id;
        let entered_a1 = tokio::time::timeout(Duration::from_secs(3), entered_rx.recv())
            .await
            .expect("agent 1 must hold slot")
            .unwrap();
        assert_eq!(entered_a1, agent_1_id);

        let paused_turn = engine
            .submit_turn(
                &owner,
                &auth,
                &ai_service,
                Some(org_id.as_str()),
                &sess2,
                CreateChatTurnRequest {
                    content: "Paused agent must still wait for slot".into(),
                    mode: ChatTurnMode::Send,
                },
            )
            .await
            .unwrap()
            .turn
            .id;

        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let snap = hosts.scheduler().snapshot(&org_id, &HostId::local());
                if snap.active_runs == 1 && snap.queued_runs == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("paused agent must queue behind agent 1 on host_local");
        assert!(
            entered_rx.try_recv().is_err(),
            "paused agent must NEVER bypass max_concurrent_runs = 1"
        );
        assert_eq!(
            backend
                .get_chat_turn(&org_id, &sess2, &paused_turn)
                .await
                .unwrap()
                .unwrap()
                .status,
            ChatTurnStatus::Queued
        );

        // Release Agent 1 -> Paused Agent 2 now flows through and completes cleanly.
        release_notify.notify_one();
        let entered_paused = tokio::time::timeout(Duration::from_secs(3), entered_rx.recv())
            .await
            .expect("paused agent must run once slot frees")
            .unwrap();
        assert_eq!(entered_paused, agent_2_id);
        release_notify.notify_one();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let t = backend
                    .get_chat_turn(&org_id, &sess2, &paused_turn)
                    .await
                    .unwrap()
                    .unwrap();
                let snap = hosts.scheduler().snapshot(&org_id, &HostId::local());
                if t.status == ChatTurnStatus::Completed
                    && snap.active_runs == 0
                    && snap.queued_runs == 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("paused agent turn must complete and release slot");
    }

    #[tokio::test]
    async fn host_reassignment_between_slot_acquire_and_execute_releases_old_and_enforces_new_host()
    {
        use crate::auth::SecretCipher;
        use crate::hosts::{HostService, HostSlotAcquireOutcome, UpdateHostRequest};
        use crate::owner::backend::{LinkedHostRecord, NewChatSessionInput};
        use crate::runtime::{
            HarnessCapabilities, HarnessProviderDescriptor, ManagedCodexConfig,
            ManagedCodexTransport, ProviderAuthManager, ProviderCliTransport,
        };
        use dispatch_core::{
            Agent, AgentId, ChatScopeKind, HostId, Organization, ServerConfig, Team, TeamId,
        };

        struct SignalMockProvider {
            entered_tx: tokio::sync::mpsc::UnboundedSender<()>,
        }

        #[async_trait::async_trait]
        impl HarnessProvider for SignalMockProvider {
            fn runtime_kind(&self) -> RuntimeKind {
                RuntimeKind::Codex
            }
            fn descriptor(&self) -> HarnessProviderDescriptor {
                HarnessProviderDescriptor {
                    runtime_kind: RuntimeKind::Codex,
                    provider_id: "codex-rebind-mock".to_string(),
                    display_name: "Codex Rebind Mock".to_string(),
                    configured: true,
                    models: vec!["gpt-5.3-codex".to_string()],
                    capabilities: HarnessCapabilities {
                        supports_streaming: true,
                        supports_session_resume: false,
                        supports_steer: false,
                        supports_interrupt: true,
                        supports_mcp: false,
                        supports_worktree_edits: false,
                        supports_native_compact: false,
                    },
                }
            }
            async fn run_turn(
                &self,
                _req: ChatProviderTurnRequest,
                event_tx: mpsc::Sender<ChatTurnEvent>,
            ) -> Result<crate::runtime::ChatProviderTurnOutput, ChatProviderError> {
                let _ = self.entered_tx.send(());
                let _ = event_tx
                    .send(ChatTurnEvent::TurnStarted {
                        runtime_kind: RuntimeKind::Codex,
                        model: Some("gpt-5.3-codex".to_string()),
                        resumed_session: false,
                    })
                    .await;
                Ok(crate::runtime::ChatProviderTurnOutput {
                    new_handle: None,
                    final_text: Some("ok".to_string()),
                    model: Some("gpt-5.3-codex".to_string()),
                    interrupted: false,
                })
            }
            async fn steer_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _guidance: &str,
            ) -> Result<(), ChatProviderError> {
                Err(ChatProviderError::UnsupportedCapability("steer"))
            }
            async fn interrupt_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _reason: &str,
            ) -> Result<(), ChatProviderError> {
                Ok(())
            }
        }

        struct NoopCli;
        #[async_trait::async_trait]
        impl ProviderCliTransport for NoopCli {
            fn binary_exists(&self, _binary: &str) -> bool {
                false
            }
            async fn run_command(
                &self,
                _spec: crate::runtime::CliCommandSpec,
            ) -> Result<crate::runtime::CliCommandOutput, crate::runtime::ProviderAuthError>
            {
                Err(crate::runtime::ProviderAuthError::BinaryNotFound(
                    "x".into(),
                ))
            }
            async fn spawn_login(
                &self,
                _spec: crate::runtime::CliLoginSpec,
            ) -> Result<
                Box<dyn crate::runtime::ProviderAuthProcess>,
                crate::runtime::ProviderAuthError,
            > {
                Err(crate::runtime::ProviderAuthError::BinaryNotFound(
                    "x".into(),
                ))
            }
        }

        struct NoopCodex;
        #[async_trait::async_trait]
        impl ManagedCodexTransport for NoopCodex {
            async fn spawn(
                &self,
                _config: &ManagedCodexConfig,
            ) -> Result<Box<dyn crate::runtime::ManagedCodexProcess>, ChatProviderError>
            {
                Err(ChatProviderError::Unconfigured)
            }
        }

        let org_id = OrgId::new("org_rebind_slot").unwrap();
        let team_id = TeamId::new("team_rebind_slot").unwrap();
        let agent_id = AgentId::new("agent_rebind_slot").unwrap();
        let old_host = HostId::new("host_old_slot").unwrap();
        let new_host = HostId::local();

        let backend = Arc::new(crate::owner::InMemoryOwnerBackend::new());
        backend
            .seed_organization(
                Organization::new(org_id.clone(), "Rebind Org", "rebind-org").unwrap(),
            )
            .await
            .unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
            .await
            .unwrap();
        backend
            .seed_linked_host(LinkedHostRecord {
                id: old_host.clone(),
                org_id: org_id.clone(),
                name: "Old Remote".into(),
                kind: "remote".into(),
                token_hash: Some("hash_old_slot".into()),
                status: "active".into(),
                hostname: None,
                os: None,
                arch: None,
                daemon_version: None,
                installed_runtimes_json: json!({}),
                max_concurrent_runs: Some(1),
                last_seen_at: Some(Utc::now()),
                created_at: Utc::now(),
                updated_at: Utc::now(),
            })
            .await;
        // Agent is currently assigned to `new_host` (`host_local`), simulating a reassignment
        // that occurred right after initial slot acquisition on `old_host`.
        backend
            .seed_agent(
                Agent::new(
                    agent_id.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    "Rebound Agent",
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(backend.clone(), Arc::clone(&cfg));
        let auth = AuthService::in_memory(cfg);
        let ai_service = WorkspaceAiService::unconfigured();
        let tmp = tempfile::tempdir().unwrap();
        let hosts = HostService::new(
            SecretCipher::generate_ephemeral().unwrap(),
            Arc::new(ProviderAuthManager::with_transport(
                Arc::new(NoopCli),
                Duration::from_secs(60),
            )),
            Arc::new(NoopCodex),
            tmp.path().to_path_buf(),
            "dispatch-mcp".to_string(),
        );
        hosts
            .update_host(
                &owner,
                Some(org_id.as_str()),
                &new_host,
                UpdateHostRequest {
                    max_concurrent_runs: Some(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let session_id = ChatSessionId::new("chat_rebind_1").unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: session_id.clone(),
                org_id: org_id.clone(),
                agent_id: agent_id.clone(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                title: "Rebind Session".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: Some(ChatAutonomyMode::PlanReadOnly),
            })
            .await
            .unwrap();
        let turn_id = ChatTurnId::new("turn_rebind_1").unwrap();
        let (_, _, turn_rec) = backend
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id: turn_id.clone(),
                owner_message_id: ChatMessageId::new("cmsg_rebind_1").unwrap(),
                org_id: org_id.clone(),
                session_id: session_id.clone(),
                mode: ChatTurnMode::Send,
                initial_status: ChatTurnStatus::Running,
                content: "Execute after host reassignment".into(),
            })
            .await
            .unwrap();

        // Hold a stale permit on `old_host` AND occupy `new_host`'s only slot with a blocker.
        let HostSlotAcquireOutcome::Acquired(stale_old_permit) = hosts
            .scheduler()
            .acquire(
                org_id.clone(),
                old_host.clone(),
                Some(1),
                Arc::new(Notify::new()),
            )
            .await
        else {
            panic!("acquire old_host permit");
        };
        let HostSlotAcquireOutcome::Acquired(new_host_blocker) = hosts
            .scheduler()
            .acquire(
                org_id.clone(),
                new_host.clone(),
                Some(1),
                Arc::new(Notify::new()),
            )
            .await
        else {
            panic!("acquire new_host blocker");
        };
        assert_eq!(
            hosts.scheduler().snapshot(&org_id, &old_host).active_runs,
            1
        );
        assert_eq!(
            hosts.scheduler().snapshot(&org_id, &new_host).active_runs,
            1
        );

        let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
        let engine = ChatRuntimeEngine::new(
            HarnessProviderRegistry::default_unconfigured(),
            Arc::new(NoopChatWorktreeManager),
        )
        .with_provider(Arc::new(SignalMockProvider { entered_tx }))
        .with_host_service(hosts.clone());

        let engine_run = engine.clone();
        let owner_run = owner.clone();
        let auth_run = auth.clone();
        let ai_run = ai_service.clone();
        let org_run = org_id.clone();
        let sess_run = session_id.clone();
        let exec_task = tokio::spawn(async move {
            engine_run
                .execute_single_turn(
                    &owner_run,
                    &auth_run,
                    &ai_run,
                    &org_run,
                    "Rebind Org",
                    &sess_run,
                    turn_rec,
                    Arc::new(AtomicBool::new(false)),
                    Arc::new(StdMutex::new(None)),
                    Some(stale_old_permit),
                )
                .await;
        });

        // `execute_single_turn` MUST release `old_host` immediately and queue behind `new_host_blocker`!
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let old_snap = hosts.scheduler().snapshot(&org_id, &old_host);
                let new_snap = hosts.scheduler().snapshot(&org_id, &new_host);
                if old_snap.active_runs == 0
                    && new_snap.active_runs == 1
                    && new_snap.queued_runs == 1
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("old_host permit must be released and new_host limit enforced");
        assert!(
            entered_rx.try_recv().is_err(),
            "turn must not run while new_host is at capacity"
        );

        // Dropping `new_host_blocker` lets the turn proceed and complete cleanly!
        drop(new_host_blocker);
        tokio::time::timeout(Duration::from_secs(3), entered_rx.recv())
            .await
            .expect("turn must run once new_host frees")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), exec_task)
            .await
            .expect("exec_task finishes")
            .unwrap();

        assert_eq!(
            hosts.scheduler().snapshot(&org_id, &old_host).active_runs,
            0
        );
        assert_eq!(
            hosts.scheduler().snapshot(&org_id, &new_host).active_runs,
            0
        );
        assert_eq!(
            hosts.scheduler().snapshot(&org_id, &new_host).queued_runs,
            0
        );
    }

    #[tokio::test]
    async fn execute_single_turn_interrupts_when_agent_disabled_or_session_archived_during_reacquire()
     {
        use crate::auth::SecretCipher;
        use crate::hosts::{HostService, HostSlotAcquireOutcome, UpdateHostRequest};
        use crate::owner::backend::{
            AgentConfigMutation, ChatSessionMutation, NewChatSessionInput,
        };
        use crate::runtime::{
            HarnessCapabilities, HarnessProviderDescriptor, ManagedCodexConfig,
            ManagedCodexTransport, ProviderAuthManager, ProviderCliTransport,
        };
        use dispatch_core::{
            Agent, AgentId, ChatScopeKind, ChatSessionStatus, HostId, Organization, ServerConfig,
            Team, TeamId,
        };

        struct FailIfRunProvider {
            ran: Arc<AtomicBool>,
        }

        #[async_trait::async_trait]
        impl HarnessProvider for FailIfRunProvider {
            fn runtime_kind(&self) -> RuntimeKind {
                RuntimeKind::Codex
            }
            fn descriptor(&self) -> HarnessProviderDescriptor {
                HarnessProviderDescriptor {
                    runtime_kind: RuntimeKind::Codex,
                    provider_id: "codex-never-run".to_string(),
                    display_name: "Codex Never Run".to_string(),
                    configured: true,
                    models: vec!["gpt-5.3-codex".to_string()],
                    capabilities: HarnessCapabilities {
                        supports_streaming: true,
                        supports_session_resume: false,
                        supports_steer: false,
                        supports_interrupt: true,
                        supports_mcp: false,
                        supports_worktree_edits: false,
                        supports_native_compact: false,
                    },
                }
            }
            async fn run_turn(
                &self,
                _req: ChatProviderTurnRequest,
                _event_tx: mpsc::Sender<ChatTurnEvent>,
            ) -> Result<crate::runtime::ChatProviderTurnOutput, ChatProviderError> {
                self.ran.store(true, Ordering::SeqCst);
                Ok(crate::runtime::ChatProviderTurnOutput {
                    new_handle: None,
                    final_text: Some("should not run".to_string()),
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
                Err(ChatProviderError::UnsupportedCapability("steer"))
            }
            async fn interrupt_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _reason: &str,
            ) -> Result<(), ChatProviderError> {
                Ok(())
            }
        }

        struct NoopCli;
        #[async_trait::async_trait]
        impl ProviderCliTransport for NoopCli {
            fn binary_exists(&self, _binary: &str) -> bool {
                false
            }
            async fn run_command(
                &self,
                _spec: crate::runtime::CliCommandSpec,
            ) -> Result<crate::runtime::CliCommandOutput, crate::runtime::ProviderAuthError>
            {
                Err(crate::runtime::ProviderAuthError::BinaryNotFound(
                    "x".into(),
                ))
            }
            async fn spawn_login(
                &self,
                _spec: crate::runtime::CliLoginSpec,
            ) -> Result<
                Box<dyn crate::runtime::ProviderAuthProcess>,
                crate::runtime::ProviderAuthError,
            > {
                Err(crate::runtime::ProviderAuthError::BinaryNotFound(
                    "x".into(),
                ))
            }
        }

        struct NoopCodex;
        #[async_trait::async_trait]
        impl ManagedCodexTransport for NoopCodex {
            async fn spawn(
                &self,
                _config: &ManagedCodexConfig,
            ) -> Result<Box<dyn crate::runtime::ManagedCodexProcess>, ChatProviderError>
            {
                Err(ChatProviderError::Unconfigured)
            }
        }

        let org_id = OrgId::new("org_reacq_int").unwrap();
        let team_id = TeamId::new("team_reacq_int").unwrap();
        let agent_a = AgentId::new("agent_reacq_disable").unwrap();
        let agent_b = AgentId::new("agent_reacq_archive").unwrap();
        let host = HostId::local();

        let backend = Arc::new(crate::owner::InMemoryOwnerBackend::new());
        backend
            .seed_organization(Organization::new(org_id.clone(), "Reacq Org", "reacq-org").unwrap())
            .await
            .unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
            .await
            .unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_a.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    "Disable Me",
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_b.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    "Archive Me",
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(backend.clone(), Arc::clone(&cfg));
        let auth = AuthService::in_memory(cfg);
        let ai_service = WorkspaceAiService::unconfigured();
        let tmp = tempfile::tempdir().unwrap();
        let hosts = HostService::new(
            SecretCipher::generate_ephemeral().unwrap(),
            Arc::new(ProviderAuthManager::with_transport(
                Arc::new(NoopCli),
                Duration::from_secs(60),
            )),
            Arc::new(NoopCodex),
            tmp.path().to_path_buf(),
            "dispatch-mcp".to_string(),
        );
        hosts
            .update_host(
                &owner,
                Some(org_id.as_str()),
                &host,
                UpdateHostRequest {
                    max_concurrent_runs: Some(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let ran = Arc::new(AtomicBool::new(false));
        let engine = ChatRuntimeEngine::new(
            HarnessProviderRegistry::default_unconfigured(),
            Arc::new(NoopChatWorktreeManager),
        )
        .with_provider(Arc::new(FailIfRunProvider {
            ran: Arc::clone(&ran),
        }))
        .with_host_service(hosts.clone());

        // Hold the sole host slot so both re-acquisitions wait inside `execute_single_turn`.
        let HostSlotAcquireOutcome::Acquired(blocker) = hosts
            .scheduler()
            .acquire(
                org_id.clone(),
                host.clone(),
                Some(1),
                Arc::new(Notify::new()),
            )
            .await
        else {
            panic!("blocker permit");
        };

        // Case 1: Agent disabled while waiting in permit re-acquisition loop -> turn interrupted cleanly.
        let sess_a = ChatSessionId::new("chat_reacq_a").unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sess_a.clone(),
                org_id: org_id.clone(),
                agent_id: agent_a.clone(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                title: "Disable Test".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: Some(ChatAutonomyMode::PlanReadOnly),
            })
            .await
            .unwrap();
        let turn_a = ChatTurnId::new("turn_reacq_a").unwrap();
        let (_, _, turn_a_rec) = backend
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id: turn_a.clone(),
                owner_message_id: ChatMessageId::new("cmsg_reacq_a").unwrap(),
                org_id: org_id.clone(),
                session_id: sess_a.clone(),
                mode: ChatTurnMode::Send,
                initial_status: ChatTurnStatus::Running,
                content: "Wait for slot".into(),
            })
            .await
            .unwrap();

        let task_a = tokio::spawn({
            let engine = engine.clone();
            let owner = owner.clone();
            let auth = auth.clone();
            let ai_service = ai_service.clone();
            let org_id = org_id.clone();
            let sess_a = sess_a.clone();
            async move {
                engine
                    .execute_single_turn(
                        &owner,
                        &auth,
                        &ai_service,
                        &org_id,
                        "Reacq Org",
                        &sess_a,
                        turn_a_rec,
                        Arc::new(AtomicBool::new(false)),
                        Arc::new(StdMutex::new(None)),
                        None,
                    )
                    .await;
            }
        });

        tokio::time::timeout(Duration::from_secs(3), async {
            while hosts.scheduler().snapshot(&org_id, &host).queued_runs < 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("task_a waiting on host slot");

        backend
            .mutate_agent_config(
                &org_id,
                &agent_a,
                &AgentConfigMutation {
                    status: Some(AgentStatus::Disabled),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        engine.notify_waiting_sessions_for_agent(&org_id, &agent_a);

        tokio::time::timeout(Duration::from_secs(3), task_a)
            .await
            .expect("task_a must exit cleanly after agent disabled")
            .unwrap();
        let finalized_a = backend
            .get_chat_turn(&org_id, &sess_a, &turn_a)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(finalized_a.status, ChatTurnStatus::Interrupted);
        assert!(
            finalized_a
                .error_summary
                .as_deref()
                .unwrap_or("")
                .contains("disabled")
        );

        // Case 2: Session archived while waiting in permit re-acquisition loop -> turn interrupted cleanly.
        let sess_b = ChatSessionId::new("chat_reacq_b").unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sess_b.clone(),
                org_id: org_id.clone(),
                agent_id: agent_b.clone(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                title: "Archive Test".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: Some(ChatAutonomyMode::PlanReadOnly),
            })
            .await
            .unwrap();
        let turn_b = ChatTurnId::new("turn_reacq_b").unwrap();
        let (_, _, turn_b_rec) = backend
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id: turn_b.clone(),
                owner_message_id: ChatMessageId::new("cmsg_reacq_b").unwrap(),
                org_id: org_id.clone(),
                session_id: sess_b.clone(),
                mode: ChatTurnMode::Send,
                initial_status: ChatTurnStatus::Running,
                content: "Wait for slot".into(),
            })
            .await
            .unwrap();

        let task_b = tokio::spawn({
            let engine = engine.clone();
            let owner = owner.clone();
            let auth = auth.clone();
            let ai_service = ai_service.clone();
            let org_id = org_id.clone();
            let sess_b = sess_b.clone();
            async move {
                engine
                    .execute_single_turn(
                        &owner,
                        &auth,
                        &ai_service,
                        &org_id,
                        "Reacq Org",
                        &sess_b,
                        turn_b_rec,
                        Arc::new(AtomicBool::new(false)),
                        Arc::new(StdMutex::new(None)),
                        None,
                    )
                    .await;
            }
        });

        tokio::time::timeout(Duration::from_secs(3), async {
            while hosts.scheduler().snapshot(&org_id, &host).queued_runs < 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("task_b waiting on host slot");

        backend
            .mutate_chat_session(
                &org_id,
                &sess_b,
                &ChatSessionMutation {
                    status: Some(ChatSessionStatus::Archived),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        engine.notify_waiting_session(&org_id, &sess_b);

        tokio::time::timeout(Duration::from_secs(3), task_b)
            .await
            .expect("task_b must exit cleanly after session archived")
            .unwrap();
        let finalized_b = backend
            .get_chat_turn(&org_id, &sess_b, &turn_b)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(finalized_b.status, ChatTurnStatus::Interrupted);
        assert!(
            finalized_b
                .error_summary
                .as_deref()
                .unwrap_or("")
                .contains("archived")
        );

        assert!(!ran.load(Ordering::SeqCst), "provider must never run");
        drop(blocker);
        assert_eq!(hosts.scheduler().snapshot(&org_id, &host).active_runs, 0);
        assert_eq!(hosts.scheduler().snapshot(&org_id, &host).queued_runs, 0);

        // Case 3: Shutdown racing with an already-matching permit must interrupt BEFORE
        // starting the turn with "Interrupted by server shutdown" and drop the permit cleanly.
        let sess_c = ChatSessionId::new("chat_reacq_c").unwrap();
        let agent_c = AgentId::new("agent_reacq_shutdown").unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_c.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    "Shutdown Race",
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sess_c.clone(),
                org_id: org_id.clone(),
                agent_id: agent_c.clone(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                title: "Shutdown Race Test".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: Some(ChatAutonomyMode::PlanReadOnly),
            })
            .await
            .unwrap();
        let turn_c = ChatTurnId::new("turn_reacq_c").unwrap();
        let (_, _, turn_c_rec) = backend
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id: turn_c.clone(),
                owner_message_id: ChatMessageId::new("cmsg_reacq_c").unwrap(),
                org_id: org_id.clone(),
                session_id: sess_c.clone(),
                mode: ChatTurnMode::Send,
                initial_status: ChatTurnStatus::Running,
                content: "Should interrupt on shutdown".into(),
            })
            .await
            .unwrap();
        let HostSlotAcquireOutcome::Acquired(matching_permit) = hosts
            .scheduler()
            .acquire(
                org_id.clone(),
                host.clone(),
                Some(1),
                Arc::new(Notify::new()),
            )
            .await
        else {
            panic!("matching permit");
        };
        engine.shutdown();
        engine
            .execute_single_turn(
                &owner,
                &auth,
                &ai_service,
                &org_id,
                "Reacq Org",
                &sess_c,
                turn_c_rec,
                Arc::new(AtomicBool::new(false)),
                Arc::new(StdMutex::new(None)),
                Some(matching_permit),
            )
            .await;
        let finalized_c = backend
            .get_chat_turn(&org_id, &sess_c, &turn_c)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(finalized_c.status, ChatTurnStatus::Interrupted);
        assert_eq!(
            finalized_c.error_summary.as_deref(),
            Some("Interrupted by server shutdown")
        );
        assert!(
            !ran.load(Ordering::SeqCst),
            "provider must never run on shutdown"
        );
        assert_eq!(hosts.scheduler().snapshot(&org_id, &host).active_runs, 0);
    }

    #[tokio::test]
    async fn host_slot_db_backoff_scales_exponentially_and_wakes_promptly_on_shutdown() {
        assert_eq!(host_slot_db_backoff_delay(0), Duration::from_millis(100));
        assert_eq!(host_slot_db_backoff_delay(1), Duration::from_millis(200));
        assert_eq!(host_slot_db_backoff_delay(2), Duration::from_millis(400));
        assert_eq!(host_slot_db_backoff_delay(3), Duration::from_millis(800));
        assert_eq!(host_slot_db_backoff_delay(4), Duration::from_millis(1_600));
        assert_eq!(host_slot_db_backoff_delay(5), Duration::from_millis(3_200));
        assert_eq!(host_slot_db_backoff_delay(6), Duration::from_millis(5_000));
        assert_eq!(host_slot_db_backoff_delay(20), Duration::from_millis(5_000));

        let engine = ChatRuntimeEngine::new(
            HarnessProviderRegistry::default_unconfigured(),
            Arc::new(NoopChatWorktreeManager),
        );

        // Verify consecutive calls advance retry_count exponentially (100ms + 200ms = 300ms)
        // and resetting retry_count on recovery returns delay to 100ms.
        let mut retries = 0u32;
        let start = std::time::Instant::now();
        assert!(engine.wait_host_slot_db_backoff(&mut retries).await);
        assert_eq!(retries, 1);
        assert!(engine.wait_host_slot_db_backoff(&mut retries).await);
        assert_eq!(retries, 2);
        assert!(
            start.elapsed() >= Duration::from_millis(250),
            "exponential backoff must sleep 100ms + 200ms across consecutive failures, elapsed={:?}",
            start.elapsed()
        );
        // Simulate recovery clearing retry counter.
        retries = 0;
        assert_eq!(
            host_slot_db_backoff_delay(retries),
            Duration::from_millis(100)
        );

        // Verify `shutdown()` wakes an active 5-second capped backoff sleep promptly.
        let engine_wait = engine.clone();
        let sleep_task = tokio::spawn(async move {
            let mut capped_retries = 6u32; // 5_000ms cap
            engine_wait
                .wait_host_slot_db_backoff(&mut capped_retries)
                .await
        });
        tokio::time::sleep(Duration::from_millis(25)).await;
        let wake_start = std::time::Instant::now();
        engine.shutdown();
        let continued = tokio::time::timeout(Duration::from_millis(500), sleep_task)
            .await
            .expect("shutdown must wake active 5s backoff sleep promptly")
            .expect("sleep task join");
        assert!(!continued, "backoff wait must return false on shutdown");
        assert!(
            wake_start.elapsed() < Duration::from_millis(500),
            "shutdown wakeup should be immediate, took {:?}",
            wake_start.elapsed()
        );
    }

    #[tokio::test]
    async fn execute_single_turn_post_acquire_get_agent_errors_escalate_and_hit_retry_limit() {
        use crate::auth::SecretCipher;
        use crate::hosts::HostService;
        use crate::owner::backend::NewChatSessionInput;
        use crate::runtime::{
            ManagedCodexConfig, ManagedCodexTransport, ProviderAuthManager, ProviderCliTransport,
        };
        use dispatch_core::{
            Agent, AgentId, ChatScopeKind, HostId, Organization, ServerConfig, Team, TeamId,
        };

        struct NoopCli;
        #[async_trait::async_trait]
        impl ProviderCliTransport for NoopCli {
            fn binary_exists(&self, _binary: &str) -> bool {
                false
            }
            async fn run_command(
                &self,
                _spec: crate::runtime::CliCommandSpec,
            ) -> Result<crate::runtime::CliCommandOutput, crate::runtime::ProviderAuthError>
            {
                Err(crate::runtime::ProviderAuthError::BinaryNotFound(
                    "x".into(),
                ))
            }
            async fn spawn_login(
                &self,
                _spec: crate::runtime::CliLoginSpec,
            ) -> Result<
                Box<dyn crate::runtime::ProviderAuthProcess>,
                crate::runtime::ProviderAuthError,
            > {
                Err(crate::runtime::ProviderAuthError::BinaryNotFound(
                    "x".into(),
                ))
            }
        }

        struct NoopCodex;
        #[async_trait::async_trait]
        impl ManagedCodexTransport for NoopCodex {
            async fn spawn(
                &self,
                _config: &ManagedCodexConfig,
            ) -> Result<Box<dyn crate::runtime::ManagedCodexProcess>, ChatProviderError>
            {
                Err(ChatProviderError::Unconfigured)
            }
        }

        let org_id = OrgId::new("org_post_acq_err").unwrap();
        let team_id = TeamId::new("team_post_acq_err").unwrap();
        let agent_id = AgentId::new("agent_post_acq_err").unwrap();
        let host = HostId::local();

        let backend = Arc::new(crate::owner::InMemoryOwnerBackend::new());
        backend
            .seed_organization(
                Organization::new(org_id.clone(), "PostAcq Org", "post-acq-org").unwrap(),
            )
            .await
            .unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
            .await
            .unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_id.clone(),
                    org_id.clone(),
                    team_id,
                    "PostAcq Agent",
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(backend.clone(), Arc::clone(&cfg));
        let auth = AuthService::in_memory(cfg);
        let ai_service = WorkspaceAiService::unconfigured();
        let tmp = tempfile::tempdir().unwrap();
        let hosts = HostService::new(
            SecretCipher::generate_ephemeral().unwrap(),
            Arc::new(ProviderAuthManager::with_transport(
                Arc::new(NoopCli),
                Duration::from_secs(60),
            )),
            Arc::new(NoopCodex),
            tmp.path().to_path_buf(),
            "dispatch-mcp".to_string(),
        );

        let engine = ChatRuntimeEngine::new(
            HarnessProviderRegistry::default_unconfigured(),
            Arc::new(NoopChatWorktreeManager),
        )
        .with_host_service(hosts.clone());

        let sess_id = ChatSessionId::new("chat_post_acq_err").unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sess_id.clone(),
                org_id: org_id.clone(),
                agent_id: agent_id.clone(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                title: "Post-Acquire DB Error Test".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: Some(ChatAutonomyMode::PlanReadOnly),
            })
            .await
            .unwrap();
        let turn_id = ChatTurnId::new("turn_post_acq_err").unwrap();
        let (_, _, turn_rec) = backend
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id: turn_id.clone(),
                owner_message_id: ChatMessageId::new("cmsg_post_acq_err").unwrap(),
                org_id: org_id.clone(),
                session_id: sess_id.clone(),
                mode: ChatTurnMode::Send,
                initial_status: ChatTurnStatus::Running,
                content: "Trigger post-acquire errors".into(),
            })
            .await
            .unwrap();

        // Repeatedly fail ONLY the post-acquire `get_agent` refresh while pre-acquire reads and
        // `scheduler.acquire` succeed: backoff must escalate (100+200+400+800+1600 = 3100ms) and
        // hit `REACQUIRE_DB_RETRY_LIMIT` cleanly on attempt 6 instead of resetting and looping forever.
        *engine
            .test_fail_post_acquire_get_agent_remaining
            .lock()
            .unwrap() = 100;
        let started = std::time::Instant::now();
        tokio::time::timeout(
            Duration::from_secs(10),
            engine.execute_single_turn(
                &owner,
                &auth,
                &ai_service,
                &org_id,
                "PostAcq Org",
                &sess_id,
                turn_rec,
                Arc::new(AtomicBool::new(false)),
                Arc::new(StdMutex::new(None)),
                None,
            ),
        )
        .await
        .expect("post-acquire DB errors must terminate at REACQUIRE_DB_RETRY_LIMIT");

        assert!(
            started.elapsed() >= Duration::from_millis(2_800),
            "exponential backoff across 5 retries should sleep ~3.1s, elapsed={:?}",
            started.elapsed()
        );
        // 5 retried failures + 1 final failure reaching REACQUIRE_DB_RETRY_LIMIT = 6 calls.
        assert_eq!(
            *engine
                .test_fail_post_acquire_get_agent_remaining
                .lock()
                .unwrap(),
            94
        );
        let finalized = backend
            .get_chat_turn(&org_id, &sess_id, &turn_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(finalized.status, ChatTurnStatus::Failed);
        assert_eq!(
            finalized.error_summary.as_deref(),
            Some("Unable to verify assigned agent after host slot wait")
        );
        assert_eq!(hosts.scheduler().snapshot(&org_id, &host).active_runs, 0);
    }

    #[tokio::test]
    async fn workspace_chat_session_scoped_approvals_approve_reject_cancel_and_block_privileged() {
        use crate::auth::{OwnerPrincipal, SessionKind};
        use crate::owner::backend::NewChatSessionInput;
        use crate::owner::types::{CreateChatTurnRequest, ResolveChatApprovalRequest};
        use crate::runtime::{
            ChatProviderTurnOutput, HarnessCapabilities, HarnessProviderDescriptor,
        };
        use dispatch_core::{
            ActionType, Agent, AgentId, ChatScopeKind, Organization, PolicyScope, Product,
            ProductId, ProductPolicy, ProductStatus, ServerConfig, Team, TeamId,
            clamp_autonomy_for_runtime,
        };

        struct ApprovalFlowProvider {
            runtime_kind: RuntimeKind,
            observed_decisions: Arc<StdMutex<Vec<String>>>,
        }

        #[async_trait::async_trait]
        impl HarnessProvider for ApprovalFlowProvider {
            fn runtime_kind(&self) -> RuntimeKind {
                self.runtime_kind
            }
            fn descriptor(&self) -> HarnessProviderDescriptor {
                HarnessProviderDescriptor {
                    runtime_kind: self.runtime_kind,
                    provider_id: "approval-flow-mock".to_string(),
                    display_name: "Approval Flow Mock".to_string(),
                    configured: true,
                    models: vec!["mock-v1".to_string()],
                    capabilities: HarnessCapabilities {
                        supports_streaming: true,
                        supports_session_resume: false,
                        supports_mcp: false,
                        supports_steer: false,
                        supports_interrupt: false,
                        supports_worktree_edits: false,
                        supports_native_compact: false,
                    },
                }
            }
            async fn run_turn(
                &self,
                req: ChatProviderTurnRequest,
                event_tx: mpsc::Sender<ChatTurnEvent>,
            ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
                let _ = event_tx
                    .send(ChatTurnEvent::TurnStarted {
                        runtime_kind: self.runtime_kind,
                        model: Some("mock-v1".to_string()),
                        resumed_session: false,
                    })
                    .await;
                let bridge = req.approval_bridge.as_ref().expect("approval bridge wired");
                let (action, summary) = if req.prompt.contains("DEPLOY_PROD") {
                    (
                        ActionType::DeployProduction,
                        "Deploy release to production".to_string(),
                    )
                } else if req.prompt.contains("MODIFY_INFRA") {
                    (
                        ActionType::ModifyInfrastructure,
                        "Run terraform apply".to_string(),
                    )
                } else if req.prompt.contains("MERGE_PR") {
                    (
                        ActionType::MergePullRequest,
                        "Merge pull request #42".to_string(),
                    )
                } else if req.prompt.contains("RUN_TESTS") {
                    (
                        ActionType::RunTests,
                        "Run touch approval-test.txt".to_string(),
                    )
                } else {
                    (
                        ActionType::PushCode,
                        "Write workspace file approval-test.txt".to_string(),
                    )
                };
                match bridge
                    .request_approval(ChatApprovalRequest {
                        action,
                        summary,
                        repository: req.repository.clone(),
                    })
                    .await
                {
                    None => {
                        self.observed_decisions
                            .lock()
                            .unwrap()
                            .push("blocked".to_string());
                        Ok(ChatProviderTurnOutput {
                            new_handle: None,
                            final_text: Some("Blocked as expected".to_string()),
                            model: Some("mock-v1".to_string()),
                            interrupted: false,
                        })
                    }
                    Some(mut pending) => {
                        let decision = pending
                            .receiver_mut()
                            .await
                            .expect("owner resolution must arrive");
                        let label = if decision.is_approved() {
                            "approved"
                        } else {
                            "rejected"
                        };
                        self.observed_decisions
                            .lock()
                            .unwrap()
                            .push(label.to_string());
                        Ok(ChatProviderTurnOutput {
                            new_handle: None,
                            final_text: Some(format!("Outcome: {label}")),
                            model: Some("mock-v1".to_string()),
                            interrupted: false,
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
                Err(ChatProviderError::UnsupportedCapability("steer"))
            }

            async fn interrupt_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _reason: &str,
            ) -> Result<(), ChatProviderError> {
                Ok(())
            }
        }

        let org_id = OrgId::new("org_ws_appr").unwrap();
        let team_id = TeamId::new("team_ws_appr").unwrap();
        let agent_id = AgentId::new("agent_ws_appr").unwrap();
        let prod_id = ProductId::new("prod_ws_appr").unwrap();

        let backend = Arc::new(crate::owner::InMemoryOwnerBackend::new());
        backend
            .seed_organization(
                Organization::new(org_id.clone(), "Workspace Approval Org", "ws-appr-org").unwrap(),
            )
            .await
            .unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
            .await
            .unwrap();
        let agent = Agent::new(
            agent_id.clone(),
            org_id.clone(),
            team_id,
            "Workspace Agent",
            "Engineer",
            RuntimeKind::Antigravity,
        )
        .unwrap();
        assert_eq!(
            agent.chat_autonomy_mode(),
            ChatAutonomyMode::ApprovalRequired
        );
        backend.seed_agent(agent).await.unwrap();
        backend
            .seed_product(
                Product::new(
                    prod_id.clone(),
                    org_id.clone(),
                    "Core Product",
                    "core-product",
                    "Core product for approval delegation",
                    ProductStatus::Active,
                )
                .unwrap(),
            )
            .await;
        backend
            .seed_product_policy(ProductPolicy::new(
                org_id.clone(),
                prod_id.clone(),
                PolicyScope::default(),
            ))
            .await;

        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(backend.clone(), Arc::clone(&cfg));
        let auth = AuthService::in_memory(cfg);
        let ai_service = WorkspaceAiService::unconfigured();
        let principal = OwnerPrincipal {
            session_id: "sess_owner_test".to_string(),
            subject: "owner_test".to_string(),
            email: Some("owner@example.test".to_string()),
            name: Some("Test Owner".to_string()),
            kind: SessionKind::WebCookie,
            expires_at: Utc::now() + chrono::Duration::hours(1),
        };

        // Verify non-Codex AutoApprove rejection on config mutation and runtime clamp to AutoEdit.
        let bad_auto_approve = owner
            .update_agent_config(
                &auth,
                Some(org_id.as_str()),
                &agent_id,
                crate::owner::types::UpdateAgentConfigRequest {
                    name: None,
                    role: None,
                    team_id: None,
                    runtime_kind: None,
                    availability: None,
                    chat_autonomy_mode: Some(ChatAutonomyMode::AutoApprove),
                    host_id: None,
                    clear_host_id: false,
                    reports_to: None,
                    clear_reports_to: false,
                    model: None,
                    clear_model: false,
                    profile: None,
                    clear_profile: false,
                },
            )
            .await;
        assert!(
            matches!(bad_auto_approve, Err(OwnerError::BadRequest(_))),
            "Antigravity must reject AutoApprove on config update"
        );
        assert_eq!(
            clamp_autonomy_for_runtime(RuntimeKind::Antigravity, ChatAutonomyMode::AutoApprove),
            ChatAutonomyMode::AutoEdit
        );
        assert_eq!(
            clamp_autonomy_for_runtime(RuntimeKind::CursorCloud, ChatAutonomyMode::AutoApprove),
            ChatAutonomyMode::AutoEdit
        );
        assert_eq!(
            clamp_autonomy_for_runtime(RuntimeKind::Codex, ChatAutonomyMode::AutoApprove),
            ChatAutonomyMode::AutoApprove
        );

        let observed = Arc::new(StdMutex::new(Vec::<String>::new()));
        let provider: Arc<dyn HarnessProvider> = Arc::new(ApprovalFlowProvider {
            runtime_kind: RuntimeKind::Antigravity,
            observed_decisions: Arc::clone(&observed),
        });
        let mut registry = HarnessProviderRegistry::default_unconfigured();
        registry.register(provider);
        let engine = ChatRuntimeEngine::new(registry, Arc::new(NoopChatWorktreeManager));

        // 1. Workspace session (`product_id: None`, `repository: None`) in ApprovalRequired mode.
        let ws_sess_id = ChatSessionId::new("chat_ws_appr_1").unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: ws_sess_id.clone(),
                org_id: org_id.clone(),
                agent_id: agent_id.clone(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                title: "Workspace Approval Test".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: Some(ChatAutonomyMode::ApprovalRequired),
            })
            .await
            .unwrap();

        // 1a. Non-privileged action approved via `resolve_chat_approval`.
        let t1 = engine
            .submit_turn(
                &owner,
                &auth,
                &ai_service,
                Some(org_id.as_str()),
                &ws_sess_id,
                CreateChatTurnRequest {
                    content: "Please edit workspace file".to_string(),
                    mode: ChatTurnMode::Send,
                },
            )
            .await
            .expect("submit turn 1");

        let mut card_id_1: Option<DecisionCardId> = None;
        for _ in 0..50 {
            let evs = engine
                .list_events(&owner, Some(org_id.as_str()), &ws_sess_id, 0, false)
                .await
                .unwrap();
            if let Some(id_str) = evs.events.iter().find_map(|e| {
                (e.event_type == "approval_requested")
                    .then(|| e.payload["decision_card_id"].as_str())
                    .flatten()
            }) {
                card_id_1 = Some(DecisionCardId::new(id_str).unwrap());
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let card_1 = card_id_1.expect("workspace approval_requested must emit decision_card_id");
        assert_eq!(
            engine.pending_session_approval_count(&org_id, &ws_sess_id),
            1
        );
        let mut summary = owner
            .get_chat_session(Some(org_id.as_str()), &ws_sess_id, Some(20), None)
            .await
            .unwrap()
            .session;
        engine.enrich_session_summary(&mut summary);
        assert_eq!(summary.pending_approval_count, 1);

        let res_1 = engine
            .resolve_chat_approval(
                &owner,
                &ai_service,
                &principal,
                Some(org_id.as_str()),
                &ws_sess_id,
                &card_1,
                ResolveChatApprovalRequest {
                    approve: true,
                    note: None,
                    org_id: None,
                },
            )
            .await
            .expect("resolve workspace approval");
        assert!(res_1.approved);
        assert_eq!(res_1.resolution, "approved");
        assert_eq!(
            engine.pending_session_approval_count(&org_id, &ws_sess_id),
            0
        );

        // Duplicate resolution must return 409 Conflict.
        let dup = engine
            .resolve_chat_approval(
                &owner,
                &ai_service,
                &principal,
                Some(org_id.as_str()),
                &ws_sess_id,
                &card_1,
                ResolveChatApprovalRequest {
                    approve: true,
                    note: None,
                    org_id: None,
                },
            )
            .await;
        assert!(matches!(dup, Err(OwnerError::Conflict(_))));

        let mut t1_done = false;
        for _ in 0..50 {
            if let Some(rec) = backend
                .get_chat_turn(&org_id, &ws_sess_id, &t1.turn.id)
                .await
                .unwrap()
                && rec.status == ChatTurnStatus::Completed
            {
                t1_done = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(t1_done, "turn 1 must complete after workspace approval");

        // 1b. Non-privileged action rejected via `resolve_chat_approval`.
        let t2 = engine
            .submit_turn(
                &owner,
                &auth,
                &ai_service,
                Some(org_id.as_str()),
                &ws_sess_id,
                CreateChatTurnRequest {
                    content: "Please RUN_TESTS now".to_string(),
                    mode: ChatTurnMode::Send,
                },
            )
            .await
            .expect("submit turn 2");
        let mut card_id_2: Option<DecisionCardId> = None;
        for _ in 0..50 {
            let evs = engine
                .list_events(&owner, Some(org_id.as_str()), &ws_sess_id, 0, false)
                .await
                .unwrap();
            if let Some(id_str) = evs.events.iter().rev().find_map(|e| {
                (e.event_type == "approval_requested" && e.turn_id.as_ref() == Some(&t2.turn.id))
                    .then(|| e.payload["decision_card_id"].as_str())
                    .flatten()
            }) {
                card_id_2 = Some(DecisionCardId::new(id_str).unwrap());
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let card_2 = card_id_2.expect("turn 2 approval_requested must emit decision_card_id");
        let res_2 = engine
            .resolve_chat_approval(
                &owner,
                &ai_service,
                &principal,
                Some(org_id.as_str()),
                &ws_sess_id,
                &card_2,
                ResolveChatApprovalRequest {
                    approve: false,
                    note: Some("Declined in workspace".to_string()),
                    org_id: None,
                },
            )
            .await
            .expect("reject workspace approval");
        assert!(!res_2.approved);
        assert_eq!(res_2.resolution, "rejected");

        let mut t2_done = false;
        for _ in 0..50 {
            if let Some(rec) = backend
                .get_chat_turn(&org_id, &ws_sess_id, &t2.turn.id)
                .await
                .unwrap()
                && rec.status == ChatTurnStatus::Completed
            {
                t2_done = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(t2_done, "turn 2 must complete after workspace rejection");

        // 1c. Privileged actions (DeployProduction, ModifyInfrastructure, MergePullRequest) on
        //     Workspace session MUST still fail closed!
        for prompt in [
            "Please DEPLOY_PROD",
            "Please MODIFY_INFRA",
            "Please MERGE_PR",
        ] {
            let t_priv = engine
                .submit_turn(
                    &owner,
                    &auth,
                    &ai_service,
                    Some(org_id.as_str()),
                    &ws_sess_id,
                    CreateChatTurnRequest {
                        content: prompt.to_string(),
                        mode: ChatTurnMode::Send,
                    },
                )
                .await
                .expect("submit privileged turn");
            let mut done = false;
            for _ in 0..50 {
                if let Some(rec) = backend
                    .get_chat_turn(&org_id, &ws_sess_id, &t_priv.turn.id)
                    .await
                    .unwrap()
                    && rec.status == ChatTurnStatus::Completed
                {
                    done = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(done, "privileged workspace turn must settle cleanly");
        }
        assert_eq!(
            *observed.lock().unwrap(),
            vec!["approved", "rejected", "blocked", "blocked", "blocked"]
        );

        // 1d. Cancel-vs-resolve race, timeout `take_waiter()` ownership, recoverable
        //     `append_chat_event` rollback on resolve, and fail-closed `ApprovalRequested`
        //     persistence failure!
        let ws_sess_rec = backend
            .get_chat_session(&org_id, &ws_sess_id)
            .await
            .unwrap()
            .unwrap();
        let (_, _, approval_turn) = backend
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                org_id: org_id.clone(),
                session_id: ws_sess_id.clone(),
                turn_id: ChatTurnId::new("turn_live_approvals").unwrap(),
                owner_message_id: ChatMessageId::new("cmsg_live_approvals").unwrap(),
                content: "Exercise live approvals".into(),
                mode: ChatTurnMode::Send,
                initial_status: ChatTurnStatus::Running,
            })
            .await
            .unwrap();
        let bridge = EngineChatApprovalBridge {
            engine: engine.clone(),
            backend: backend.clone(),
            auth: auth.clone(),
            ai_service: ai_service.clone(),
            org_id: org_id.clone(),
            session: ws_sess_rec.clone(),
            turn_id: approval_turn.id.clone(),
            worker_token_id: None,
            token_renew_interval: CHAT_APPROVAL_TOKEN_RENEW_INTERVAL,
        };
        let mut p_cancel = bridge
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "Race cancel first".to_string(),
                repository: None,
            })
            .await
            .expect("session approval created");
        let cancel_id = p_cancel.decision_card_id().clone();
        assert_eq!(
            bridge
                .cancel_approval(&cancel_id, "timed_out", "timeout")
                .await,
            CancelApprovalOutcome::Cancelled
        );
        // Critical: after timeout `cancel_approval` cancels a session-scoped approval,
        // `take_waiter()` MUST return `true` so AcpChatProvider/CodexChatProvider emit the
        // durable `ApprovalResolved { resolution: "timed_out" }` event!
        assert!(
            p_cancel.take_waiter(),
            "timed-out session approval must still report unclaimed waiter so timed_out event is emitted"
        );
        let late_resolve = engine
            .resolve_chat_approval(
                &owner,
                &ai_service,
                &principal,
                Some(org_id.as_str()),
                &ws_sess_id,
                &cancel_id,
                ResolveChatApprovalRequest {
                    approve: true,
                    note: None,
                    org_id: None,
                },
            )
            .await;
        assert!(matches!(late_resolve, Err(OwnerError::Conflict(_))));
        drop(p_cancel);

        // Recoverable `append_chat_event` failure in `resolve_chat_approval`:
        // first call returns Err(Internal), restores `Pending` without waking `rx`, and retry succeeds!
        let mut p_retry = bridge
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "Recoverable append failure".to_string(),
                repository: None,
            })
            .await
            .expect("retry approval created");
        let retry_id = p_retry.decision_card_id().clone();
        *engine
            .test_fail_session_approval_resolve_append_remaining
            .lock()
            .unwrap() = 1;
        let first_err = engine
            .resolve_chat_approval(
                &owner,
                &ai_service,
                &principal,
                Some(org_id.as_str()),
                &ws_sess_id,
                &retry_id,
                ResolveChatApprovalRequest {
                    approve: true,
                    note: None,
                    org_id: None,
                },
            )
            .await;
        assert!(matches!(first_err, Err(OwnerError::Internal)));
        assert_eq!(
            engine.pending_session_approval_count(&org_id, &ws_sess_id),
            1,
            "failed append_chat_event must restore Pending state"
        );
        assert!(
            matches!(
                p_retry.receiver_mut().try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ),
            "failed append_chat_event must NOT wake the harness waiter"
        );
        let retry_ok = engine
            .resolve_chat_approval(
                &owner,
                &ai_service,
                &principal,
                Some(org_id.as_str()),
                &ws_sess_id,
                &retry_id,
                ResolveChatApprovalRequest {
                    approve: true,
                    note: None,
                    org_id: None,
                },
            )
            .await
            .expect("retry after transient append_chat_event failure must succeed");
        assert!(retry_ok.approved);
        let retry_decision = p_retry
            .receiver_mut()
            .await
            .expect("retry must deliver decision to waiter");
        assert!(retry_decision.is_approved());
        assert!(
            !p_retry.take_waiter(),
            "owner-claimed waiter must return false from take_waiter() to prevent duplicate event"
        );
        assert_eq!(
            bridge
                .cancel_approval(&retry_id, "timed_out", "timeout")
                .await,
            CancelApprovalOutcome::AlreadyResolved
        );
        drop(p_retry);

        // Fail closed when persisting `ApprovalRequested` fails for a session-scoped approval!
        *engine
            .test_fail_session_approval_request_append_remaining
            .lock()
            .unwrap() = 1;
        let blocked_req = bridge
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "Fail persisting approval_requested".to_string(),
                repository: None,
            })
            .await;
        assert!(
            blocked_req.is_none(),
            "failed ApprovalRequested persistence must fail closed and return None"
        );
        assert_eq!(
            engine.pending_session_approval_count(&org_id, &ws_sess_id),
            0,
            "failed ApprovalRequested persistence must not leave a dangling pending waiter"
        );

        engine
            .emit_and_finalize_interrupted_turn(backend.as_ref(), &approval_turn, "Done".into())
            .await;

        // 2. Product-scoped session approval resolved via `resolve_chat_approval` delegates cleanly
        //    to the durable `DecisionCard` and resumes the paused turn!
        let prod_sess_id = ChatSessionId::new("chat_prod_appr_1").unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: prod_sess_id.clone(),
                org_id: org_id.clone(),
                agent_id: agent_id.clone(),
                scope_kind: ChatScopeKind::Product,
                product_id: Some(prod_id.clone()),
                project_id: None,
                ticket_id: None,
                title: "Product Approval Delegation Test".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: Some(ChatAutonomyMode::ApprovalRequired),
            })
            .await
            .unwrap();
        let t_prod = engine
            .submit_turn(
                &owner,
                &auth,
                &ai_service,
                Some(org_id.as_str()),
                &prod_sess_id,
                CreateChatTurnRequest {
                    content: "Please RUN_TESTS in product scope".to_string(),
                    mode: ChatTurnMode::Send,
                },
            )
            .await
            .expect("submit product turn");
        let mut prod_card_id: Option<DecisionCardId> = None;
        for _ in 0..50 {
            let evs = engine
                .list_events(&owner, Some(org_id.as_str()), &prod_sess_id, 0, false)
                .await
                .unwrap();
            if let Some(id_str) = evs.events.iter().find_map(|e| {
                (e.event_type == "approval_requested")
                    .then(|| e.payload["decision_card_id"].as_str())
                    .flatten()
            }) {
                prod_card_id = Some(DecisionCardId::new(id_str).unwrap());
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let prod_card = prod_card_id.expect("product approval_requested emits decision_card_id");
        // Verify cross-session isolation: resolving `prod_card` against `ws_sess_id` returns 404!
        let wrong_session = engine
            .resolve_chat_approval(
                &owner,
                &ai_service,
                &principal,
                Some(org_id.as_str()),
                &ws_sess_id,
                &prod_card,
                ResolveChatApprovalRequest {
                    approve: true,
                    note: None,
                    org_id: None,
                },
            )
            .await;
        assert!(matches!(wrong_session, Err(OwnerError::NotFound(_))));

        let prod_res = engine
            .resolve_chat_approval(
                &owner,
                &ai_service,
                &principal,
                Some(org_id.as_str()),
                &prod_sess_id,
                &prod_card,
                ResolveChatApprovalRequest {
                    approve: true,
                    note: None,
                    org_id: None,
                },
            )
            .await
            .expect("resolve product decision card via chat approval endpoint");
        assert!(prod_res.approved);
        let mut prod_done = false;
        for _ in 0..50 {
            if let Some(rec) = backend
                .get_chat_turn(&org_id, &prod_sess_id, &t_prod.turn.id)
                .await
                .unwrap()
                && rec.status == ChatTurnStatus::Completed
            {
                prod_done = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(prod_done, "product turn must complete after delegation");

        // 2b. Rejecting a DB-backed DecisionCard via `resolve_chat_approval` with `note: None`
        //     must default the note to `"Rejected from chat"` and succeed with 200 OK!
        let t_prod_rej = engine
            .submit_turn(
                &owner,
                &auth,
                &ai_service,
                Some(org_id.as_str()),
                &prod_sess_id,
                CreateChatTurnRequest {
                    content: "Please RUN_TESTS for blank-note rejection".to_string(),
                    mode: ChatTurnMode::Send,
                },
            )
            .await
            .expect("submit product rejection turn");
        let mut prod_rej_card_id: Option<DecisionCardId> = None;
        for _ in 0..50 {
            let evs = engine
                .list_events(&owner, Some(org_id.as_str()), &prod_sess_id, 0, false)
                .await
                .unwrap();
            if let Some(id_str) = evs.events.iter().rev().find_map(|e| {
                (e.event_type == "approval_requested"
                    && e.turn_id.as_ref() == Some(&t_prod_rej.turn.id))
                .then(|| e.payload["decision_card_id"].as_str())
                .flatten()
            }) {
                prod_rej_card_id = Some(DecisionCardId::new(id_str).unwrap());
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let prod_rej_card =
            prod_rej_card_id.expect("second product approval_requested emits decision_card_id");
        let prod_rej_res = engine
            .resolve_chat_approval(
                &owner,
                &ai_service,
                &principal,
                Some(org_id.as_str()),
                &prod_sess_id,
                &prod_rej_card,
                ResolveChatApprovalRequest {
                    approve: false,
                    note: None,
                    org_id: None,
                },
            )
            .await
            .expect("rejecting DB-backed card with note: None must default note and succeed");
        assert!(!prod_rej_res.approved);
        assert_eq!(prod_rej_res.resolution, "rejected");
        let mut prod_rej_done = false;
        for _ in 0..50 {
            if let Some(rec) = backend
                .get_chat_turn(&org_id, &prod_sess_id, &t_prod_rej.turn.id)
                .await
                .unwrap()
                && rec.status == ChatTurnStatus::Completed
            {
                prod_rej_done = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            prod_rej_done,
            "product turn must complete after blank-note rejection"
        );

        // 3. End-to-end session-scoped approval timeout emits durable `ApprovalResolved` with
        //    `resolution == "timed_out"`!
        struct TimeoutApprovalProvider;
        #[async_trait::async_trait]
        impl HarnessProvider for TimeoutApprovalProvider {
            fn runtime_kind(&self) -> RuntimeKind {
                RuntimeKind::Antigravity
            }
            fn descriptor(&self) -> HarnessProviderDescriptor {
                HarnessProviderDescriptor {
                    runtime_kind: RuntimeKind::Antigravity,
                    provider_id: "timeout-mock".to_string(),
                    display_name: "Timeout Mock".to_string(),
                    configured: true,
                    models: vec!["mock-v1".to_string()],
                    capabilities: HarnessCapabilities {
                        supports_streaming: true,
                        supports_session_resume: false,
                        supports_mcp: false,
                        supports_steer: false,
                        supports_interrupt: false,
                        supports_worktree_edits: false,
                        supports_native_compact: false,
                    },
                }
            }
            async fn run_turn(
                &self,
                req: ChatProviderTurnRequest,
                event_tx: mpsc::Sender<ChatTurnEvent>,
            ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
                let bridge = req.approval_bridge.as_ref().expect("approval bridge wired");
                let mut pending = bridge
                    .request_approval(ChatApprovalRequest {
                        action: ActionType::RunTests,
                        summary: "Wait until approval times out".to_string(),
                        repository: None,
                    })
                    .await
                    .expect("session approval created");
                let card_id = pending.decision_card_id().clone();
                let wait = req.approval_timeout.unwrap_or(Duration::from_millis(50));
                assert!(
                    tokio::time::timeout(wait, pending.receiver_mut())
                        .await
                        .is_err()
                );
                let outcome = bridge
                    .cancel_approval(&card_id, "timed_out", "approval request timed out")
                    .await;
                assert_eq!(outcome, CancelApprovalOutcome::Cancelled);
                let removed = pending.take_waiter();
                drop(pending);
                assert!(removed, "take_waiter must return true after timeout cancel");
                let _ = event_tx
                    .send(ChatTurnEvent::ApprovalResolved {
                        decision_card_id: Some(card_id),
                        approved: false,
                        resolution: "timed_out".to_string(),
                        reason: Some("approval request timed out".to_string()),
                    })
                    .await;
                Ok(ChatProviderTurnOutput {
                    new_handle: None,
                    final_text: Some("Timed out cleanly".to_string()),
                    model: Some("mock-v1".to_string()),
                    interrupted: false,
                })
            }
            async fn steer_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _guidance: &str,
            ) -> Result<(), ChatProviderError> {
                Err(ChatProviderError::UnsupportedCapability("steer"))
            }
            async fn interrupt_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _reason: &str,
            ) -> Result<(), ChatProviderError> {
                Ok(())
            }
        }

        let mut timeout_reg = HarnessProviderRegistry::default_unconfigured();
        timeout_reg.register(Arc::new(TimeoutApprovalProvider));
        let timeout_engine = ChatRuntimeEngine::new(timeout_reg, Arc::new(NoopChatWorktreeManager))
            .with_approval_timeout(Duration::from_millis(50));
        let t_timeout = timeout_engine
            .submit_turn(
                &owner,
                &auth,
                &ai_service,
                Some(org_id.as_str()),
                &ws_sess_id,
                CreateChatTurnRequest {
                    content: "Trigger approval timeout".to_string(),
                    mode: ChatTurnMode::Send,
                },
            )
            .await
            .expect("submit timeout turn");
        let mut timeout_done = false;
        for _ in 0..50 {
            if let Some(rec) = backend
                .get_chat_turn(&org_id, &ws_sess_id, &t_timeout.turn.id)
                .await
                .unwrap()
                && rec.status == ChatTurnStatus::Completed
            {
                timeout_done = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(timeout_done, "timeout turn must complete cleanly");
        let timeout_evs = timeout_engine
            .list_events(&owner, Some(org_id.as_str()), &ws_sess_id, 0, false)
            .await
            .unwrap();
        assert!(
            timeout_evs.events.iter().any(|e| {
                e.turn_id.as_ref() == Some(&t_timeout.turn.id)
                    && e.event_type == "approval_resolved"
                    && e.payload["approved"] == false
                    && e.payload["resolution"] == "timed_out"
                    && e.payload["decision_card_id"].is_string()
            }),
            "timed-out session approval must persist durable approval_resolved(resolution=timed_out)"
        );
    }

    #[tokio::test]
    async fn session_approval_resolving_guard_rolls_back_on_drop_and_concurrent_resolve_waits() {
        use crate::auth::{OwnerPrincipal, SessionKind};
        use crate::owner::backend::NewChatSessionInput;
        use crate::owner::types::ResolveChatApprovalRequest;
        use dispatch_core::{
            ActionType, Agent, AgentId, ChatScopeKind, Organization, ServerConfig, Team, TeamId,
        };

        let org_id = OrgId::new("org_res_guard").unwrap();
        let team_id = TeamId::new("team_res_guard").unwrap();
        let agent_id = AgentId::new("agent_res_guard").unwrap();
        let sess_id = ChatSessionId::new("chat_res_guard").unwrap();
        let turn_id = ChatTurnId::new("turn_res_guard").unwrap();

        let backend = Arc::new(crate::owner::InMemoryOwnerBackend::new());
        backend
            .seed_organization(Organization::new(org_id.clone(), "Guard Org", "guard-org").unwrap())
            .await
            .unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
            .await
            .unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_id.clone(),
                    org_id.clone(),
                    team_id,
                    "Guard Agent",
                    "Engineer",
                    RuntimeKind::Antigravity,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sess_id.clone(),
                org_id: org_id.clone(),
                agent_id,
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                title: "Resolving Guard Test".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: Some(ChatAutonomyMode::ApprovalRequired),
            })
            .await
            .unwrap();
        backend
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id: turn_id.clone(),
                owner_message_id: ChatMessageId::new("cmsg_res_guard").unwrap(),
                org_id: org_id.clone(),
                session_id: sess_id.clone(),
                mode: ChatTurnMode::Send,
                initial_status: ChatTurnStatus::Running,
                content: "Guard turn".into(),
            })
            .await
            .unwrap();

        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let auth = AuthService::in_memory(Arc::clone(&cfg));
        let owner = OwnerService::new(backend.clone(), cfg);
        let ai_service = WorkspaceAiService::unconfigured();
        let principal = OwnerPrincipal {
            session_id: "sess_guard_owner".to_string(),
            subject: "guard_owner".to_string(),
            email: Some("owner@example.test".to_string()),
            name: Some("Guard Owner".to_string()),
            kind: SessionKind::WebCookie,
            expires_at: Utc::now() + chrono::Duration::hours(1),
        };
        let engine = ChatRuntimeEngine::new(
            HarnessProviderRegistry::default_unconfigured(),
            Arc::new(NoopChatWorktreeManager),
        );
        let sess_rec = backend
            .get_chat_session(&org_id, &sess_id)
            .await
            .unwrap()
            .unwrap();
        let bridge = Arc::new(EngineChatApprovalBridge {
            engine: engine.clone(),
            backend: backend.clone(),
            auth,
            ai_service: ai_service.clone(),
            org_id: org_id.clone(),
            session: sess_rec,
            turn_id,
            worker_token_id: None,
            token_renew_interval: CHAT_APPROVAL_TOKEN_RENEW_INTERVAL,
        });

        // 1. Cancelling the outer HTTP `resolve_chat_approval` future mid-`append_chat_event`
        //    must keep the spawned commit task running to completion: delivering the decision to
        //    the paused harness and waking a concurrent `cancel_approval` as `AlreadyResolved`
        //    (never rolling back a committed write or deadlocking!).
        let mut p1 = bridge
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "Outer HTTP cancel mid-commit completes cleanly".to_string(),
                repository: None,
            })
            .await
            .expect("approval 1 created");
        let card1 = p1.decision_card_id().clone();

        // Catch up read cursor while approval 1 is pending so `needs_attention` is set and
        // `was_caught_up == true` when `resolve_chat_approval` runs.
        let read_while_pending = engine
            .mark_session_read(
                &owner,
                Some(org_id.as_str()),
                &sess_id,
                MarkChatSessionReadRequest { read_seq: None },
            )
            .await
            .expect("mark session read while pending");
        assert!(read_while_pending.session.needs_attention);

        let (entered_tx1, entered_rx1) = oneshot::channel();
        let (release_tx1, release_rx1) = oneshot::channel();
        *engine
            .test_pause_session_approval_resolve_append
            .lock()
            .unwrap() = Some((entered_tx1, release_rx1));

        let resolve_task1 = tokio::spawn({
            let engine = engine.clone();
            let owner = owner.clone();
            let ai_service = ai_service.clone();
            let principal = principal.clone();
            let org_str = org_id.as_str().to_string();
            let sess_id = sess_id.clone();
            let card1 = card1.clone();
            async move {
                engine
                    .resolve_chat_approval(
                        &owner,
                        &ai_service,
                        &principal,
                        Some(&org_str),
                        &sess_id,
                        &card1,
                        ResolveChatApprovalRequest {
                            approve: true,
                            note: None,
                            org_id: None,
                        },
                    )
                    .await
            }
        });
        entered_rx1
            .await
            .expect("resolve_task1 entered shielded commit task");

        let cancel_task = tokio::spawn({
            let bridge = Arc::clone(&bridge);
            let card1 = card1.clone();
            async move {
                bridge
                    .cancel_approval(&card1, "timed_out", "approval timed out")
                    .await
            }
        });
        tokio::task::yield_now().await;

        // Abort/drop the outer HTTP resolve future while the DB commit is in flight.
        resolve_task1.abort();
        let _ = resolve_task1.await;

        // Release the in-flight DB commit -> shielded task commits, delivers decision, and wakes
        // concurrent `cancel_approval` with `AlreadyResolved`!
        let _ = release_tx1.send(());
        let cancel_outcome = tokio::time::timeout(Duration::from_secs(1), cancel_task)
            .await
            .expect("shielded commit must wake concurrent cancel_approval without deadlock")
            .expect("cancel task join");
        assert_eq!(cancel_outcome, CancelApprovalOutcome::AlreadyResolved);
        let delivered1 = tokio::time::timeout(Duration::from_secs(1), p1.receiver_mut())
            .await
            .expect("shielded commit must deliver decision to paused harness")
            .expect("decision received");
        assert!(delivered1.is_approved());
        assert!(
            !p1.take_waiter(),
            "committed owner resolution must make take_waiter return false"
        );
        drop(p1);

        // Shielded task must also clear `needs_attention` after the outer HTTP future aborted!
        let mut attention_cleared = false;
        for _ in 0..50 {
            if let Some(s) = backend.get_chat_session(&org_id, &sess_id).await.unwrap()
                && !s.needs_attention
            {
                attention_cleared = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            attention_cleared,
            "shielded resolve task must clear needs_attention even when outer HTTP future is aborted"
        );

        // 2. Concurrent `resolve_chat_approval` arriving while first is `Resolving` waits on
        //    `done` and succeeds cleanly when the first `append_chat_event` fails!
        let mut p2 = bridge
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "Concurrent resolve waits and wins after first fails".to_string(),
                repository: None,
            })
            .await
            .expect("approval 2 created");
        let card2 = p2.decision_card_id().clone();

        let (entered_tx2, entered_rx2) = oneshot::channel();
        let (release_tx2, release_rx2) = oneshot::channel();
        *engine
            .test_pause_session_approval_resolve_append
            .lock()
            .unwrap() = Some((entered_tx2, release_rx2));
        *engine
            .test_fail_session_approval_resolve_append_remaining
            .lock()
            .unwrap() = 1;

        let first_resolve = tokio::spawn({
            let engine = engine.clone();
            let owner = owner.clone();
            let ai_service = ai_service.clone();
            let principal = principal.clone();
            let org_str = org_id.as_str().to_string();
            let sess_id = sess_id.clone();
            let card2 = card2.clone();
            async move {
                engine
                    .resolve_chat_approval(
                        &owner,
                        &ai_service,
                        &principal,
                        Some(&org_str),
                        &sess_id,
                        &card2,
                        ResolveChatApprovalRequest {
                            approve: false,
                            note: Some("first attempt fails".to_string()),
                            org_id: None,
                        },
                    )
                    .await
            }
        });
        entered_rx2
            .await
            .expect("first_resolve entered Resolving state");

        let second_resolve = tokio::spawn({
            let engine = engine.clone();
            let owner = owner.clone();
            let ai_service = ai_service.clone();
            let principal = principal.clone();
            let org_str = org_id.as_str().to_string();
            let sess_id = sess_id.clone();
            let card2 = card2.clone();
            async move {
                engine
                    .resolve_chat_approval(
                        &owner,
                        &ai_service,
                        &principal,
                        Some(&org_str),
                        &sess_id,
                        &card2,
                        ResolveChatApprovalRequest {
                            approve: true,
                            note: None,
                            org_id: None,
                        },
                    )
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(
            !second_resolve.is_finished(),
            "concurrent resolve_chat_approval must await Resolving instead of immediately returning 409"
        );

        // Release first resolve -> fails with Internal, rolls back to Pending, wakes second!
        let _ = release_tx2.send(());
        let first_res = first_resolve.await.expect("first task join");
        assert!(matches!(first_res, Err(OwnerError::Internal)));

        let second_res = tokio::time::timeout(Duration::from_secs(1), second_resolve)
            .await
            .expect("second resolve must wake and finish promptly")
            .expect("second task join")
            .expect("second resolve must succeed after first rolled back");
        assert!(second_res.approved);
        assert_eq!(second_res.resolution, "approved");

        let delivered = p2
            .receiver_mut()
            .await
            .expect("waiter must receive second resolve decision");
        assert!(delivered.is_approved());
        assert!(!p2.take_waiter());
        drop(p2);
    }

    #[tokio::test]
    async fn chat_approval_bridge_renews_worker_token_during_wait_and_on_resume_without_reviving_revoked()
     {
        let backend = Arc::new(InMemoryOwnerBackend::new());
        let org_id = OrgId::new("org_chat_tok_renew").unwrap();
        let team_id = TeamId::new("team_chat_tok_renew").unwrap();
        let agent_id = AgentId::new("ag_chat_tok_renew").unwrap();
        let sess_id = ChatSessionId::new("csess_tok_renew").unwrap();
        let turn_id = ChatTurnId::new("cturn_tok_renew").unwrap();

        backend
            .seed_organization(
                Organization::new(org_id.clone(), "Token Renew Org", "token-renew-org").unwrap(),
            )
            .await
            .unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
            .await
            .unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_id.clone(),
                    org_id.clone(),
                    team_id,
                    "Renew Agent",
                    "Engineer",
                    RuntimeKind::Antigravity,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        backend
            .create_chat_session(&NewChatSessionInput {
                id: sess_id.clone(),
                org_id: org_id.clone(),
                agent_id: agent_id.clone(),
                title: "Token renew chat".into(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                repository: None,
                base_ref: None,
                pinned: false,
                autonomy_override: Some(ChatAutonomyMode::ApprovalRequired),
            })
            .await
            .unwrap();
        backend
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id: turn_id.clone(),
                owner_message_id: ChatMessageId::new("cmsg_tok_renew").unwrap(),
                org_id: org_id.clone(),
                session_id: sess_id.clone(),
                mode: ChatTurnMode::Send,
                initial_status: ChatTurnStatus::Running,
                content: "Wait for approval".into(),
            })
            .await
            .unwrap();

        let base = Utc::now();
        let clock_now = Arc::new(StdMutex::new(base));
        let clock_ref = Arc::clone(&clock_now);
        let clock: crate::auth::Clock = Arc::new(move || *clock_ref.lock().unwrap());
        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let auth = AuthService::new(
            cfg,
            Arc::new(crate::auth::InMemorySessionStore::new()),
            Arc::new(crate::auth::InMemoryWorkerTokenStore::new()),
            crate::auth::AuthPolicy::default(),
            clock,
        );

        let issued = auth
            .issue_chat_turn_worker_token(
                org_id.clone(),
                agent_id,
                sess_id.clone(),
                turn_id.clone(),
                Some("chat-approval-renew".to_string()),
                Some(EPHEMERAL_CHAT_MCP_TOKEN_TTL_SECS),
            )
            .await
            .expect("issue chat turn worker token");
        let token_id = issued.record.token_id.clone();
        let initial_expires_at = issued.record.expires_at;

        let engine = ChatRuntimeEngine::new(
            HarnessProviderRegistry::default_unconfigured(),
            Arc::new(NoopChatWorktreeManager),
        );
        let sess_rec = backend
            .get_chat_session(&org_id, &sess_id)
            .await
            .unwrap()
            .unwrap();
        let bridge = EngineChatApprovalBridge {
            engine: engine.clone(),
            backend: backend.clone(),
            auth: auth.clone(),
            ai_service: WorkspaceAiService::unconfigured(),
            org_id: org_id.clone(),
            session: sess_rec,
            turn_id,
            worker_token_id: Some(token_id.clone()),
            token_renew_interval: Duration::from_millis(20),
        };

        // 1. Register approval -> heartbeat extends token expiry while PendingChatApproval lives.
        let pending = bridge
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "Run long approval test".to_string(),
                repository: None,
            })
            .await
            .expect("session approval created");

        *clock_now.lock().unwrap() = base + chrono::Duration::seconds(600);
        let mut extended_by_heartbeat = false;
        for _ in 0..40 {
            if let Some(rec) = auth.worker_tokens().find_by_id(&token_id).await.unwrap()
                && rec.expires_at > initial_expires_at
            {
                extended_by_heartbeat = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(
            extended_by_heartbeat,
            "EngineChatApprovalBridge heartbeat must extend worker token while PendingChatApproval is alive"
        );
        let expiry_before_drop = auth
            .worker_tokens()
            .find_by_id(&token_id)
            .await
            .unwrap()
            .unwrap()
            .expires_at;

        // 2. Dropping PendingChatApproval stops the heartbeat task cleanly (no further ticks).
        drop(pending);
        tokio::time::sleep(Duration::from_millis(30)).await;
        *clock_now.lock().unwrap() = base + chrono::Duration::seconds(850);
        tokio::time::sleep(Duration::from_millis(60)).await;
        let expiry_after_drop = auth
            .worker_tokens()
            .find_by_id(&token_id)
            .await
            .unwrap()
            .unwrap()
            .expires_at;
        assert_eq!(
            expiry_after_drop, expiry_before_drop,
            "dropping PendingChatApproval must stop the worker token renewal heartbeat cleanly"
        );

        // 3. Advance clock past the initial 900s TTL (+1000s) and call `on_approval_wait_finished`:
        //    token is renewed again and remains valid past its initial TTL.
        *clock_now.lock().unwrap() = base + chrono::Duration::seconds(1000);
        assert!(bridge.on_approval_wait_finished().await);
        let authed = auth
            .authenticate_worker_token(issued.bearer_token.expose())
            .await
            .expect("chat worker token must remain valid past initial TTL once approved");
        assert_eq!(
            authed.expires_at,
            base + chrono::Duration::seconds(1000 + EPHEMERAL_CHAT_MCP_TOKEN_TTL_SECS)
        );

        // 4. Revoke token -> `on_approval_wait_finished` / `extend_worker_token_expiry` NEVER revives it.
        assert!(auth.revoke_worker_token(&token_id).await.unwrap());
        *clock_now.lock().unwrap() = base + chrono::Duration::seconds(1200);
        assert!(bridge.on_approval_wait_finished().await);
        let revoked_rec = auth
            .worker_tokens()
            .find_by_id(&token_id)
            .await
            .unwrap()
            .unwrap();
        assert!(revoked_rec.revoked_at.is_some());
        assert!(matches!(
            auth.authenticate_worker_token(issued.bearer_token.expose())
                .await,
            Err(crate::auth::AuthError::Unauthorized)
        ));
    }

    #[tokio::test]
    async fn chat_approval_bridge_retries_worker_token_renewal_on_transient_errors() {
        use std::sync::atomic::AtomicUsize;

        struct FlakyExtendWorkerTokenStore {
            inner: crate::auth::InMemoryWorkerTokenStore,
            fail_remaining: StdMutex<usize>,
            extend_calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl crate::auth::WorkerTokenStore for FlakyExtendWorkerTokenStore {
            async fn insert(
                &self,
                record: crate::auth::WorkerTokenRecord,
            ) -> Result<(), crate::auth::AuthStoreError> {
                self.inner.insert(record).await
            }

            async fn find_by_token_hash(
                &self,
                token_hash: &[u8; 32],
            ) -> Result<Option<crate::auth::WorkerTokenRecord>, crate::auth::AuthStoreError>
            {
                self.inner.find_by_token_hash(token_hash).await
            }

            async fn find_by_id(
                &self,
                token_id: &CredentialId,
            ) -> Result<Option<crate::auth::WorkerTokenRecord>, crate::auth::AuthStoreError>
            {
                self.inner.find_by_id(token_id).await
            }

            async fn revoke(
                &self,
                token_id: &CredentialId,
                revoked_at: chrono::DateTime<Utc>,
            ) -> Result<bool, crate::auth::AuthStoreError> {
                self.inner.revoke(token_id, revoked_at).await
            }

            async fn extend_expiry(
                &self,
                token_id: &CredentialId,
                new_expires_at: chrono::DateTime<Utc>,
            ) -> Result<bool, crate::auth::AuthStoreError> {
                self.extend_calls.fetch_add(1, Ordering::SeqCst);
                let should_fail = {
                    let mut rem = self.fail_remaining.lock().unwrap();
                    if *rem > 0 {
                        *rem -= 1;
                        true
                    } else {
                        false
                    }
                };
                if should_fail {
                    return Err(crate::auth::AuthStoreError::Storage(
                        "transient db failure".to_string(),
                    ));
                }
                self.inner.extend_expiry(token_id, new_expires_at).await
            }

            async fn revoke_for_agent(
                &self,
                org_id: &OrgId,
                agent_id: &AgentId,
                revoked_at: chrono::DateTime<Utc>,
            ) -> Result<u64, crate::auth::AuthStoreError> {
                self.inner
                    .revoke_for_agent(org_id, agent_id, revoked_at)
                    .await
            }

            async fn rotate_for_agent(
                &self,
                org_id: &OrgId,
                agent_id: &AgentId,
                replacement: crate::auth::WorkerTokenRecord,
                revoked_at: chrono::DateTime<Utc>,
            ) -> Result<u64, crate::auth::AuthStoreError> {
                self.inner
                    .rotate_for_agent(org_id, agent_id, replacement, revoked_at)
                    .await
            }

            async fn list_for_agent(
                &self,
                org_id: &OrgId,
                agent_id: &AgentId,
            ) -> Result<Vec<crate::auth::WorkerTokenRecord>, crate::auth::AuthStoreError>
            {
                self.inner.list_for_agent(org_id, agent_id).await
            }

            async fn purge_expired(
                &self,
                now: chrono::DateTime<Utc>,
            ) -> Result<u64, crate::auth::AuthStoreError> {
                self.inner.purge_expired(now).await
            }
        }

        let backend = Arc::new(InMemoryOwnerBackend::new());
        let org_id = OrgId::new("org_chat_tok_retry").unwrap();
        let team_id = TeamId::new("team_chat_tok_retry").unwrap();
        let agent_id = AgentId::new("ag_chat_tok_retry").unwrap();
        let sess_id = ChatSessionId::new("csess_tok_retry").unwrap();
        let turn_id = ChatTurnId::new("cturn_tok_retry").unwrap();

        backend
            .seed_organization(
                Organization::new(org_id.clone(), "Token Retry Org", "token-retry-org").unwrap(),
            )
            .await
            .unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
            .await
            .unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_id.clone(),
                    org_id.clone(),
                    team_id,
                    "Retry Agent",
                    "Engineer",
                    RuntimeKind::Antigravity,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sess_id.clone(),
                org_id: org_id.clone(),
                agent_id: agent_id.clone(),
                title: "Token retry chat".into(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                repository: None,
                base_ref: None,
                pinned: false,
                autonomy_override: Some(ChatAutonomyMode::ApprovalRequired),
            })
            .await
            .unwrap();

        let base = Utc::now();
        let clock_now = Arc::new(StdMutex::new(base));
        let clock_ref = Arc::clone(&clock_now);
        let clock: crate::auth::Clock = Arc::new(move || *clock_ref.lock().unwrap());
        let store = Arc::new(FlakyExtendWorkerTokenStore {
            inner: crate::auth::InMemoryWorkerTokenStore::new(),
            fail_remaining: StdMutex::new(2),
            extend_calls: AtomicUsize::new(0),
        });
        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let auth = AuthService::new(
            cfg,
            Arc::new(crate::auth::InMemorySessionStore::new()),
            store.clone(),
            crate::auth::AuthPolicy::default(),
            clock,
        );
        let issued = auth
            .issue_chat_turn_worker_token(
                org_id.clone(),
                agent_id,
                sess_id.clone(),
                turn_id.clone(),
                Some("chat-approval-retry".to_string()),
                Some(EPHEMERAL_CHAT_MCP_TOKEN_TTL_SECS),
            )
            .await
            .unwrap();
        let token_id = issued.record.token_id.clone();
        let sess_rec = backend
            .get_chat_session(&org_id, &sess_id)
            .await
            .unwrap()
            .unwrap();
        let bridge = EngineChatApprovalBridge {
            engine: ChatRuntimeEngine::new(
                HarnessProviderRegistry::new(),
                Arc::new(NoopChatWorktreeManager),
            ),
            backend: Arc::clone(&backend) as Arc<dyn OwnerBackend>,
            auth: auth.clone(),
            ai_service: WorkspaceAiService::unconfigured(),
            org_id,
            session: sess_rec,
            turn_id,
            worker_token_id: Some(token_id.clone()),
            token_renew_interval: Duration::from_secs(60),
        };

        *clock_now.lock().unwrap() = base + chrono::Duration::seconds(1000);
        assert!(bridge.on_approval_wait_finished().await);
        assert_eq!(
            store.extend_calls.load(Ordering::SeqCst),
            3,
            "renew_worker_token must retry transient failures up to 3 attempts"
        );
        let authed = auth
            .authenticate_worker_token(issued.bearer_token.expose())
            .await
            .expect("token must be renewed once 3rd retry succeeds");
        assert_eq!(
            authed.expires_at,
            base + chrono::Duration::seconds(1000 + EPHEMERAL_CHAT_MCP_TOKEN_TTL_SECS)
        );
    }

    #[tokio::test]
    async fn compact_session_preserves_native_handle_on_provider_resolution_failure() {
        use crate::hosts::HostService;
        use crate::owner::backend::{AgentHarnessAuthRecord, LinkedHostRecord};
        use crate::runtime::HarnessCapabilities;

        let backend = Arc::new(InMemoryOwnerBackend::new());
        let org_id = OrgId::new("org_cmp_preserve").unwrap();
        let team_id = TeamId::new("team_cmp_preserve").unwrap();
        let agent_codex = AgentId::new("ag_cmp_codex").unwrap();
        let agent_remote_codex = AgentId::new("ag_cmp_remote_codex").unwrap();
        let agent_acp = AgentId::new("ag_cmp_acp").unwrap();
        let remote_host_id = dispatch_core::HostId::new("host_cmp_offline").unwrap();

        backend
            .seed_organization(
                Organization::new(org_id.clone(), "Preserve Org", "preserve-org").unwrap(),
            )
            .await
            .unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
            .await
            .unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_codex.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    "Local Codex",
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        backend
            .seed_linked_host(LinkedHostRecord {
                id: remote_host_id.clone(),
                org_id: org_id.clone(),
                name: "Offline Worker".to_string(),
                kind: "remote".to_string(),
                status: "active".to_string(),
                hostname: Some("offline-worker".to_string()),
                os: Some("linux".to_string()),
                arch: Some("x86_64".to_string()),
                daemon_version: Some("0.1.0".to_string()),
                installed_runtimes_json: json!({ "codex": true }),
                token_hash: Some("hash_offline_worker".to_string()),
                max_concurrent_runs: None,
                last_seen_at: None,
                created_at: Utc::now(),
                updated_at: Utc::now(),
            })
            .await;
        backend
            .seed_agent(
                Agent::new(
                    agent_remote_codex.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    "Remote Codex",
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap()
                .with_host(remote_host_id.clone()),
            )
            .await
            .unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_acp.clone(),
                    org_id.clone(),
                    team_id,
                    "Local ACP",
                    "Architect",
                    RuntimeKind::Antigravity,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(Arc::clone(&backend) as Arc<dyn OwnerBackend>, cfg);
        let hosts = HostService::in_memory_default();
        let engine = ChatRuntimeEngine::new(
            HarnessProviderRegistry::new(),
            Arc::new(NoopChatWorktreeManager),
        )
        .with_host_service(hosts);

        // 1. Unconfigured Codex provider (LegacyFallback -> None): MUST fail closed with 503
        //    and preserve the persisted native runtime handle.
        let sid_unconfigured = ChatSessionId::new("csess_cmp_unconf").unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sid_unconfigured.clone(),
                org_id: org_id.clone(),
                agent_id: agent_codex.clone(),
                title: "Unconfigured Codex".into(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                repository: None,
                base_ref: None,
                pinned: false,
                autonomy_override: None,
            })
            .await
            .unwrap();
        backend
            .upsert_chat_runtime_handle(&AgentChatRuntimeHandleRecord {
                org_id: org_id.clone(),
                session_id: sid_unconfigured.clone(),
                runtime_kind: RuntimeKind::Codex,
                handle_json: json!({ "provider": "codex", "thread_id": "thr_unconf_1" }),
                updated_at: Utc::now(),
            })
            .await
            .unwrap();
        let err_unconf = engine
            .compact_session(&owner, Some(org_id.as_str()), &sid_unconfigured)
            .await
            .expect_err("unconfigured native-capable provider must fail closed");
        assert!(
            matches!(err_unconf, OwnerError::ServiceUnavailable(_)),
            "expected ServiceUnavailable, got {err_unconf:?}"
        );
        let preserved = backend
            .get_chat_runtime_handle(&org_id, &sid_unconfigured)
            .await
            .unwrap()
            .expect("unconfigured provider must preserve persisted handle");
        assert_eq!(preserved.handle_json["thread_id"], "thr_unconf_1");

        // 2. AuthRequired on Local Host: MUST fail closed with 503 and preserve handle.
        backend
            .upsert_agent_harness_auth(&AgentHarnessAuthRecord {
                org_id: org_id.clone(),
                agent_id: agent_codex.clone(),
                runtime_kind: RuntimeKind::Codex,
                mode: "managed_local".to_string(),
                config_json: json!({}),
                encrypted_secret_blob: None,
                secret_nonce: None,
                last_status: Some("auth_required".to_string()),
                account_hint: None,
                last_verified_at: Some(Utc::now()),
                last_error: None,
                created_at: Utc::now(),
                updated_at: Utc::now(),
            })
            .await
            .unwrap();
        let err_auth = engine
            .compact_session(&owner, Some(org_id.as_str()), &sid_unconfigured)
            .await
            .expect_err("AuthRequired on native-capable agent must fail closed");
        assert!(
            matches!(err_auth, OwnerError::ServiceUnavailable(_)),
            "expected ServiceUnavailable on AuthRequired, got {err_auth:?}"
        );
        let preserved = backend
            .get_chat_runtime_handle(&org_id, &sid_unconfigured)
            .await
            .unwrap()
            .expect("AuthRequired must preserve persisted handle");
        assert_eq!(preserved.handle_json["thread_id"], "thr_unconf_1");

        // 3. Offline remote host: MUST fail closed with 503 and preserve handle.
        let sid_remote = ChatSessionId::new("csess_cmp_offline").unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sid_remote.clone(),
                org_id: org_id.clone(),
                agent_id: agent_remote_codex.clone(),
                title: "Offline Remote Codex".into(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                repository: None,
                base_ref: None,
                pinned: false,
                autonomy_override: None,
            })
            .await
            .unwrap();
        backend
            .upsert_chat_runtime_handle(&AgentChatRuntimeHandleRecord {
                org_id: org_id.clone(),
                session_id: sid_remote.clone(),
                runtime_kind: RuntimeKind::Codex,
                handle_json: json!({ "provider": "codex", "thread_id": "thr_remote_offline_1" }),
                updated_at: Utc::now(),
            })
            .await
            .unwrap();
        let err_offline = engine
            .compact_session(&owner, Some(org_id.as_str()), &sid_remote)
            .await
            .expect_err("offline remote host must fail closed");
        assert!(
            matches!(err_offline, OwnerError::ServiceUnavailable(_)),
            "expected ServiceUnavailable on offline remote host, got {err_offline:?}"
        );
        let preserved = backend
            .get_chat_runtime_handle(&org_id, &sid_remote)
            .await
            .unwrap()
            .expect("offline remote host must preserve persisted handle");
        assert_eq!(preserved.handle_json["thread_id"], "thr_remote_offline_1");

        // 4. Non-native runtime (Antigravity) still falls back cleanly and deletes handle even
        //    when no provider is configured, AND a cleanly resolved provider declaring
        //    `supports_native_compact: false` falls back cleanly and deletes handle.
        let sid_acp = ChatSessionId::new("csess_cmp_acp_fb").unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sid_acp.clone(),
                org_id: org_id.clone(),
                agent_id: agent_acp.clone(),
                title: "ACP Fallback".into(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                repository: None,
                base_ref: None,
                pinned: false,
                autonomy_override: None,
            })
            .await
            .unwrap();
        backend
            .upsert_chat_runtime_handle(&AgentChatRuntimeHandleRecord {
                org_id: org_id.clone(),
                session_id: sid_acp.clone(),
                runtime_kind: RuntimeKind::Antigravity,
                handle_json: json!({ "provider": "antigravity", "session_id": "acp_1" }),
                updated_at: Utc::now(),
            })
            .await
            .unwrap();
        engine
            .compact_session(&owner, Some(org_id.as_str()), &sid_acp)
            .await
            .expect("non-native runtime must fall back cleanly");
        assert!(
            backend
                .get_chat_runtime_handle(&org_id, &sid_acp)
                .await
                .unwrap()
                .is_none(),
            "non-native fallback must delete persisted handle"
        );

        let mut non_native_reg = HarnessProviderRegistry::new();
        non_native_reg.register(Arc::new(crate::runtime::MockHarnessProvider::new(
            RuntimeKind::Codex,
            HarnessCapabilities {
                supports_streaming: true,
                supports_session_resume: true,
                supports_mcp: true,
                supports_steer: true,
                supports_interrupt: true,
                supports_worktree_edits: true,
                supports_native_compact: false,
            },
        )));
        let non_native_engine =
            ChatRuntimeEngine::new(non_native_reg, Arc::new(NoopChatWorktreeManager));
        non_native_engine
            .compact_session(&owner, Some(org_id.as_str()), &sid_unconfigured)
            .await
            .expect("resolved provider with supports_native_compact=false must fall back");
        assert!(
            backend
                .get_chat_runtime_handle(&org_id, &sid_unconfigured)
                .await
                .unwrap()
                .is_none(),
            "resolved non-native provider fallback must delete persisted handle"
        );
    }

    #[tokio::test]
    async fn compact_session_propagates_error_when_native_handle_refresh_fails() {
        use crate::runtime::{
            ChatSessionCompactOutput, HarnessCapabilities, MockCompactBehavior, MockHarnessProvider,
        };

        let backend = Arc::new(InMemoryOwnerBackend::new());
        let org_id = OrgId::new("org_cmp_refresh_err").unwrap();
        let team_id = TeamId::new("team_cmp_refresh_err").unwrap();
        let agent_id = AgentId::new("ag_cmp_refresh_err").unwrap();
        let sid = ChatSessionId::new("csess_cmp_refresh_err").unwrap();

        backend
            .seed_organization(
                Organization::new(org_id.clone(), "Refresh Err Org", "refresh-err-org").unwrap(),
            )
            .await
            .unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
            .await
            .unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_id.clone(),
                    org_id.clone(),
                    team_id,
                    "Codex Agent",
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sid.clone(),
                org_id: org_id.clone(),
                agent_id: agent_id.clone(),
                title: "Refresh Failure".into(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                repository: None,
                base_ref: None,
                pinned: false,
                autonomy_override: None,
            })
            .await
            .unwrap();
        let initial_updated_at = Utc::now() - chrono::Duration::seconds(10);
        backend
            .upsert_chat_runtime_handle(&AgentChatRuntimeHandleRecord {
                org_id: org_id.clone(),
                session_id: sid.clone(),
                runtime_kind: RuntimeKind::Codex,
                handle_json: json!({ "provider": "codex", "thread_id": "thr_refresh_1" }),
                updated_at: initial_updated_at,
            })
            .await
            .unwrap();

        let mock = Arc::new(MockHarnessProvider::new(
            RuntimeKind::Codex,
            HarnessCapabilities {
                supports_streaming: true,
                supports_session_resume: true,
                supports_mcp: true,
                supports_steer: true,
                supports_interrupt: true,
                supports_worktree_edits: true,
                supports_native_compact: true,
            },
        ));
        mock.push_compact_behavior(MockCompactBehavior::Succeed(ChatSessionCompactOutput {
            updated_handle: Some(json!({
                "provider": "codex",
                "thread_id": "thr_refresh_1",
                "gen": 2
            })),
            used_tokens: Some(10_000),
            max_tokens: Some(200_000),
        }));
        let mut reg = HarnessProviderRegistry::new();
        reg.register(mock.clone());
        let engine = ChatRuntimeEngine::new(reg, Arc::new(NoopChatWorktreeManager));
        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(Arc::clone(&backend) as Arc<dyn OwnerBackend>, cfg);

        // Inject upsert failure: compact_session MUST propagate the error rather than returning Ok!
        backend.set_fail_chat_runtime_handle_upserts(true).await;
        let err = engine
            .compact_session(&owner, Some(org_id.as_str()), &sid)
            .await
            .expect_err("failed native handle refresh must propagate error instead of 200 OK");
        assert!(
            matches!(err, OwnerError::Internal),
            "expected OwnerError::Internal, got {err:?}"
        );

        // Once storage recovers, native compaction succeeds and strictly advances `updated_at`
        // past the persisted `context_compacted` event timestamp.
        backend.set_fail_chat_runtime_handle_upserts(false).await;
        mock.push_compact_behavior(MockCompactBehavior::Succeed(ChatSessionCompactOutput {
            updated_handle: Some(json!({
                "provider": "codex",
                "thread_id": "thr_refresh_1",
                "gen": 3
            })),
            used_tokens: Some(9_000),
            max_tokens: Some(200_000),
        }));
        engine
            .compact_session(&owner, Some(org_id.as_str()), &sid)
            .await
            .expect("native compaction must succeed once handle upsert succeeds");
        let events = backend
            .list_chat_telemetry_events(&org_id, &sid)
            .await
            .unwrap();
        let latest_compacted = events
            .iter()
            .rev()
            .find(|e| e.event_type == "context_compacted")
            .expect("context_compacted event");
        let refreshed = backend
            .get_chat_runtime_handle(&org_id, &sid)
            .await
            .unwrap()
            .expect("refreshed handle");
        assert!(
            refreshed.updated_at > latest_compacted.created_at,
            "refreshed handle updated_at ({}) must be strictly newer than context_compacted created_at ({})",
            refreshed.updated_at,
            latest_compacted.created_at
        );
        assert_eq!(refreshed.handle_json["gen"], 3);
    }

    #[tokio::test]
    async fn native_compaction_failed_handle_upsert_does_not_delete_handle_on_next_turn() {
        use crate::runtime::{
            ChatSessionCompactOutput, HarnessCapabilities, MockCompactBehavior,
            MockHarnessProvider, MockTurnBehavior,
        };

        let backend = Arc::new(InMemoryOwnerBackend::new());
        let org_id = OrgId::new("org_cmp_keep_hdl").unwrap();
        let team_id = TeamId::new("team_cmp_keep_hdl").unwrap();
        let agent_id = AgentId::new("ag_cmp_keep_hdl").unwrap();
        let sid = ChatSessionId::new("csess_cmp_keep_hdl").unwrap();

        backend
            .seed_organization(
                Organization::new(org_id.clone(), "Keep Handle Org", "keep-handle-org").unwrap(),
            )
            .await
            .unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
            .await
            .unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_id.clone(),
                    org_id.clone(),
                    team_id,
                    "Codex Agent",
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sid.clone(),
                org_id: org_id.clone(),
                agent_id: agent_id.clone(),
                title: "Preserve Handle On Upsert Failure".into(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                repository: None,
                base_ref: None,
                pinned: false,
                autonomy_override: None,
            })
            .await
            .unwrap();
        let initial_handle = json!({ "provider": "codex", "thread_id": "thr_keep_after_err" });
        backend
            .upsert_chat_runtime_handle(&AgentChatRuntimeHandleRecord {
                org_id: org_id.clone(),
                session_id: sid.clone(),
                runtime_kind: RuntimeKind::Codex,
                handle_json: initial_handle.clone(),
                updated_at: Utc::now() - chrono::Duration::seconds(30),
            })
            .await
            .unwrap();

        let mock = Arc::new(MockHarnessProvider::new(
            RuntimeKind::Codex,
            HarnessCapabilities {
                supports_streaming: true,
                supports_session_resume: true,
                supports_mcp: true,
                supports_steer: true,
                supports_interrupt: true,
                supports_worktree_edits: true,
                supports_native_compact: true,
            },
        ));
        mock.push_compact_behavior(MockCompactBehavior::Succeed(ChatSessionCompactOutput {
            updated_handle: Some(initial_handle.clone()),
            used_tokens: Some(8_000),
            max_tokens: Some(200_000),
        }));
        mock.push_behavior(MockTurnBehavior::Complete {
            events: Vec::new(),
            final_text: "Resumed compacted thread cleanly.".to_string(),
            model: Some("codex-test".to_string()),
            new_handle: Some(initial_handle.clone()),
            delay: Duration::ZERO,
        });

        let mut reg = HarnessProviderRegistry::new();
        reg.register(mock.clone());
        let engine = ChatRuntimeEngine::new(reg, Arc::new(NoopChatWorktreeManager));
        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(Arc::clone(&backend) as Arc<dyn OwnerBackend>, cfg.clone());
        let auth = AuthService::new(
            cfg,
            Arc::new(crate::auth::InMemorySessionStore::new()),
            Arc::new(crate::auth::InMemoryWorkerTokenStore::new()),
            crate::auth::AuthPolicy::default(),
            Arc::new(Utc::now),
        );
        let ai_service = WorkspaceAiService::unconfigured();

        // Fail handle upsert during native compaction: event is persisted with
        // `preserve_runtime_handle: true`, leaving `handle.updated_at <= event.created_at`.
        backend.set_fail_chat_runtime_handle_upserts(true).await;
        let err = engine
            .compact_session(&owner, Some(org_id.as_str()), &sid)
            .await
            .expect_err("failed handle upsert must propagate error");
        assert!(matches!(err, OwnerError::Internal));

        let events = backend
            .list_chat_telemetry_events(&org_id, &sid)
            .await
            .unwrap();
        let compacted_ev = events
            .iter()
            .rev()
            .find(|e| e.event_type == "context_compacted")
            .expect("context_compacted event persisted");
        assert_eq!(
            compacted_ev.payload_json.get("preserve_runtime_handle"),
            Some(&json!(true)),
            "native context_compacted event must set preserve_runtime_handle: true"
        );
        let stored_before_turn = backend
            .get_chat_runtime_handle(&org_id, &sid)
            .await
            .unwrap()
            .expect("handle must still exist");
        assert!(
            stored_before_turn.updated_at <= compacted_ev.created_at,
            "precondition: handle updated_at is older than context_compacted event"
        );

        // Storage recovers before the next turn: the next turn MUST NOT delete the handle and
        // MUST pass the compacted handle to `run_turn` for clean resumption!
        backend.set_fail_chat_runtime_handle_upserts(false).await;
        let submitted = engine
            .submit_turn(
                &owner,
                &auth,
                &ai_service,
                Some(org_id.as_str()),
                &sid,
                CreateChatTurnRequest {
                    content: "Continue after compaction".to_string(),
                    mode: ChatTurnMode::Send,
                },
            )
            .await
            .expect("submit_turn must succeed");

        let turn_id = submitted.turn.id;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let turn = backend
                .get_chat_turn(&org_id, &sid, &turn_id)
                .await
                .unwrap()
                .expect("turn exists");
            if turn.status == ChatTurnStatus::Completed {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for turn completion; last status = {:?}",
                turn.status
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        let calls = mock.calls();
        assert_eq!(calls.len(), 1, "expected exactly one provider turn call");
        assert_eq!(
            calls[0].existing_handle.as_ref(),
            Some(&initial_handle),
            "subsequent turn must resume the preserved compacted handle instead of deleting it"
        );
        assert!(
            backend
                .get_chat_runtime_handle(&org_id, &sid)
                .await
                .unwrap()
                .is_some(),
            "persisted runtime handle must remain intact"
        );
    }
}
