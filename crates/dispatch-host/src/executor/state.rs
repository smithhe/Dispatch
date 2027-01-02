//! Executor configuration and shared state for providers, turns, and approvals.

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex as StdMutex};

use dispatch_core::{AgentId, ChatSessionId, ChatTurnId, DecisionCardId, RuntimeKind};
use dispatch_kernels::runtime::epoch_fence::{AgentEpochs, Registration};
use dispatch_server::hosts::{InstalledRuntimesSummary, RemoteTurnStartPayload};
use dispatch_server::runtime::{
    CancelApprovalOutcome, ChatApprovalDecision, HarnessProvider, ManagedCodexSupervisor,
    ManagedCodexTransport, ProviderAuthManager, ProviderCliTransport, StdManagedCodexTransport,
};
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::JoinSet;

/// Optional factory allowing deterministic test harnesses to inject mock [`HarnessProvider`]
/// instances into `dispatch-host` while exercising the real WebSocket tunnel & RPC protocol.
pub type CustomHarnessFactory =
    Arc<dyn Fn(&RemoteTurnStartPayload) -> Option<Arc<dyn HarnessProvider>> + Send + Sync>;

pub(super) type PendingApprovalMap =
    Arc<StdMutex<HashMap<String, oneshot::Sender<ChatApprovalDecision>>>>;
pub(super) type PendingRegistrationMap =
    Arc<StdMutex<HashMap<String, oneshot::Sender<Option<DecisionCardId>>>>>;
pub(super) type PendingCancelAckMap =
    Arc<StdMutex<HashMap<String, oneshot::Sender<CancelApprovalOutcome>>>>;
pub(super) type CardToApprovalMap = Arc<StdMutex<HashMap<DecisionCardId, String>>>;
pub(super) type CardServerClaimedMap = Arc<StdMutex<HashMap<DecisionCardId, Arc<AtomicBool>>>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AgentAcpProviderFingerprint {
    pub(super) runtime_kind: RuntimeKind,
    pub(super) mode: String,
    pub(super) binary: String,
}

pub(super) struct CachedAgentAcpProvider {
    pub(super) fingerprint: AgentAcpProviderFingerprint,
    pub(super) provider: Arc<dyn HarnessProvider>,
}

#[derive(Default)]
pub(super) struct CachedProviderState {
    pub(super) entries: HashMap<AgentId, CachedAgentAcpProvider>,
    pub(super) teardown_tasks: JoinSet<()>,
    pub(super) epochs: HashMap<AgentId, AgentEpochs>,
    pub(super) shutdown_epoch: u64,
    pub(super) shutting_down: bool,
}

pub(super) type CachedProviderMap = Arc<StdMutex<CachedProviderState>>;

pub(super) struct ActiveRemoteTurn {
    pub(super) registration: Registration,
    pub(super) session_id: ChatSessionId,
    pub(super) interrupt_requested: watch::Sender<Option<String>>,
    pub(super) state: TurnState,
}

pub(super) enum TurnState {
    Starting,
    Running {
        provider: Arc<dyn HarnessProvider>,
        provider_finished: Arc<AtomicBool>,
    },
    Draining,
}

/// Executes inbound `dispatch-server` RPC requests on the remote host machine.
#[derive(Clone)]
pub struct HostRuntimeExecutor {
    pub(super) data_dir: PathBuf,
    pub(super) mcp_bin: String,
    pub(super) allow_custom_binaries: bool,
    pub(super) allow_insecure_local_urls: bool,
    pub(super) auth_manager: Arc<ProviderAuthManager>,
    pub(super) codex_transport: Arc<dyn ManagedCodexTransport>,
    pub(super) managed_codex_agents: Arc<StdMutex<HashMap<AgentId, Arc<ManagedCodexSupervisor>>>>,
    pub(super) active_managed_ports: Arc<StdMutex<HashMap<u16, usize>>>,
    pub(super) cached_providers: CachedProviderMap,
    pub(super) active_turns: Arc<StdMutex<HashMap<ChatTurnId, ActiveRemoteTurn>>>,
    pub(super) next_registration_id: Arc<AtomicU64>,
    pub(super) active_turn_count: Arc<AtomicUsize>,
    pub(super) turns_drained_notify: Arc<Notify>,
    pub(super) interrupt_tasks: Arc<StdMutex<Option<JoinSet<()>>>>,
    pub(super) active_compaction_count: Arc<AtomicUsize>,
    pub(super) compactions_drained_notify: Arc<Notify>,
    pub(super) disconnect_epoch: Arc<AtomicU64>,
    pub(super) disconnect_notify: Arc<Notify>,
    pub(super) shutdown_notify: Arc<Notify>,
    pub(super) pending_registrations: PendingRegistrationMap,
    pub(super) pending_approvals: PendingApprovalMap,
    pub(super) pending_cancel_acks: PendingCancelAckMap,
    pub(super) card_to_approval: CardToApprovalMap,
    pub(super) card_server_claimed: CardServerClaimedMap,
    pub(super) custom_harness_factory: Option<CustomHarnessFactory>,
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
}
