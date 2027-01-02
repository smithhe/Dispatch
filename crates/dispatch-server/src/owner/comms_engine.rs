//! Async `@mention` multi-agent communication room turn runner, topology authorization
//! orchestrator, approval-gated room autonomy & Decision Inbox bridge, and live SSE pub/sub engine.
//!
//! Security & safety invariants:
//! - Every agent turn inside a room executes with `ChatAutonomyMode::ApprovalRequired` plus a
//!   live `CommsRoomApprovalBridge`: verified room-scoped Dispatch MCP tools and curated safe
//!   read-only inspection are auto-approved, while file writes, mutating commands, git pushes,
//!   and external actions require explicit owner approval (or fail closed with escalation guidance).
//! - Every message is bounded to at most 3 `@mentions`, never self-mentions the sender, and
//!   only mentions active participants of the room.
//! - Rooms auto-pause cleanly when reaching `turn_limit` (default 60), and `Continue` extends
//!   by `+20` turns and resumes queued turns.
//! - Ephemeral per-turn `dispatch-mcp` worker tokens are strictly restricted to the active room
//!   turn (the 5 room-scoped tools) and are automatically revoked on turn drop.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use dispatch_core::{
    ActionType, Agent, AgentId, AgentStatus, COMMS_ROOM_CONTINUE_TURN_INCREMENT, ChatAutonomyMode,
    ChatSessionId, ChatTurnId, CommsError, CommsMessageSenderKind, CommsRoomKind, CommsRoomStatus,
    CommsTurnStatus, CredentialId, DEFAULT_COMMS_ROOM_TURN_LIMIT, DecisionCard, DecisionCardId,
    DecisionCardKind, DecisionResolution, EnvironmentTier, MAX_COMMS_MENTIONS_PER_MESSAGE,
    MAX_COMMS_MESSAGE_CONTENT_LEN, OrgId, OrgRoster, Organization, ProductId, RepoIdentifier,
    RoomId, RoomMessageId, RoomTurnId, RosterError, Team, TeamId, validate_comms_mentions,
    validate_comms_message_content, validate_comms_room_title, validate_comms_room_topic,
    validate_comms_turn_limit,
};
use rand::TryRngCore as _;
use rand::rngs::OsRng;
use serde_json::{Value, json};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, broadcast, mpsc, oneshot};

use crate::auth::{AuthService, OwnerPrincipal, WorkerPrincipal};
use crate::hosts::{HostService, HostSlotAcquireOutcome, effective_agent_host_id};
use crate::runtime::{
    CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision, ChatApprovalRequest,
    ChatProviderTurnRequest, ChatTurnEvent, HarnessProvider, McpBridgeConfig, PendingChatApproval,
    RuntimeSecret,
};
use crate::storage::Redactor;

use super::OwnerError;
use super::ai::WorkspaceAiService;
use super::backend::{
    AppendChatEventInput, AppendCommsEventInput, AppendCommsMessageInput,
    COMMS_ERR_ESCALATION_CARD_MISMATCH, COMMS_ERR_ROOM_CLOSED, ClaimNextCommsTurnResult,
    CloseCommsRoomResult, CommsEventRecord, CommsMessageRecord, CommsParticipantRecord,
    CommsRoomEventSeed, CommsRoomRecord, CommsTurnRecord, CompleteCommsTurnInput,
    CreateAgentQuestionRecord, DECISION_CARD_ALREADY_RESOLVED_ERR, DecisionCardRecord,
    EnqueueCommsTurnInput, EscalateCommsRoomInput, NewCommsRoomInput,
    OWNER_ERR_TRANSIENT_DB_CONFLICT, OwnerBackend, ResolveDecisionCardInput,
    format_chat_message_preview, maintain_turn_lease, terminal_outcome_str,
};
use super::chat_engine::{ChatRuntimeEngine, format_chat_event};
use super::comms_types::{
    CommsEventItem, CommsMessageItem, CommsParticipantItem, CommsParticipantSummary,
    CommsRoomActionResponse, CommsRoomDetailResponse, CommsRoomListResponse, CommsRoomSummary,
    CommsStreamEvent, CommsTurnItem, CreateCommsRoomRequest, InviteCommsParticipantRequest,
    PauseCommsRoomRequest, PostCommsMessageRequest, PostCommsMessageResponse,
    ResolveCommsApprovalRequest, ResolveCommsApprovalResponse, WorkerCloseCommsRoomRequest,
    WorkerEscalateCommsRoomRequest, WorkerEscalateCommsRoomResponse, WorkerOpenCommsRoomRequest,
    WorkerOpenCommsRoomResponse, WorkerReachableAgentItem, WorkerReachableAgentsResponse,
};
use super::questions::{build_escalation_question_prompt, generate_question_id};
use super::service::OwnerService;
use super::types::{AgentQuestionSourceKind, AgentQuestionStatus};
use super::types::{InboxResolutionAction, ResolveInboxCardRequest};

const COMMS_ORG_BUS_CAPACITY: usize = 2048;
const DEFAULT_MAX_COMMS_STREAMS: usize = 256;
const DEFAULT_ROOM_TURN_TIMEOUT: Duration = Duration::from_secs(300);
const ROOM_APPROVAL_LEASE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
const ROOM_APPROVAL_RECONCILE_POLL_INTERVAL: Duration = Duration::from_secs(1);
const MAX_TRACKED_ROOM_APPROVALS: usize = 256;
const MAX_ESCALATION_REASON_CHARS: usize = 4000;
const MAX_ESCALATION_QUESTION_CHARS: usize = 4000;
const MAX_ESCALATION_OPTION_CHARS: usize = 400;
const ORPHAN_RUNNING_TURN_GRACE: Duration = Duration::from_secs(60);
const MIN_LEASE_WAKE_DELAY: Duration = Duration::from_millis(50);
const LEASE_WAKE_SAFETY_BUFFER: Duration = Duration::from_millis(25);
const MAX_LEASE_WAKE_RETRIES: u8 = 5;
const DEFAULT_LEASE_WAKE_RETRY_BASE_DELAY: Duration = Duration::from_secs(1);
const MAX_LEASE_WAKE_RETRY_DELAY: Duration = Duration::from_secs(30);
const COMMS_DELTA_FLUSH_INTERVAL: Duration = Duration::from_millis(120);
const COMMS_DELTA_FLUSH_MAX_BYTES: usize = 2048;
const MAX_ROOM_DETAIL_EVENTS: usize = 200;
const EPHEMERAL_COMMS_MCP_TOKEN_TTL_SECS: i64 = 900;
const MAX_ROOM_HISTORY_MESSAGES: usize = 24;
const MAX_ROOM_HISTORY_MSG_BYTES: usize = 2048;
const MAX_ROOM_LIST_LIMIT: usize = 200;
const DEFAULT_ROOM_LIST_LIMIT: usize = 100;

struct PendingInboxApprovalEntry {
    room_id: RoomId,
    turn_id: RoomTurnId,
    target_agent_id: AgentId,
    tx: oneshot::Sender<ChatApprovalDecision>,
}

type PendingInboxApprovalsMap =
    Arc<StdMutex<HashMap<(OrgId, DecisionCardId), PendingInboxApprovalEntry>>>;

enum RoomApprovalState {
    Pending {
        tx: oneshot::Sender<ChatApprovalDecision>,
    },
    Resolving {
        done: Arc<Notify>,
    },
    Resolved,
    Cancelled,
}

struct PendingRoomApprovalEntry {
    turn_id: RoomTurnId,
    target_agent_id: AgentId,
    created_at: std::time::Instant,
    waiter_claimed_by_owner: bool,
    dropped: bool,
    state: RoomApprovalState,
}

type PendingRoomApprovalsMap =
    Arc<StdMutex<HashMap<(OrgId, RoomId, DecisionCardId), PendingRoomApprovalEntry>>>;

struct ResolvingRoomApprovalGuard {
    map: PendingRoomApprovalsMap,
    key: (OrgId, RoomId, DecisionCardId),
    tx: Option<oneshot::Sender<ChatApprovalDecision>>,
    done: Arc<Notify>,
}

impl ResolvingRoomApprovalGuard {
    fn commit(mut self) -> (oneshot::Sender<ChatApprovalDecision>, Arc<Notify>) {
        let tx = self
            .tx
            .take()
            .expect("ResolvingRoomApprovalGuard committed at most once");
        {
            let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = map.get_mut(&self.key) {
                entry.state = RoomApprovalState::Resolved;
                entry.waiter_claimed_by_owner = true;
            }
        }
        (tx, Arc::clone(&self.done))
    }
}

impl Drop for ResolvingRoomApprovalGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            {
                let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(entry) = map.get_mut(&self.key)
                    && matches!(
                        &entry.state,
                        RoomApprovalState::Resolving { done }
                            if Arc::ptr_eq(done, &self.done)
                    )
                {
                    if entry.dropped {
                        entry.state = RoomApprovalState::Cancelled;
                    } else {
                        entry.state = RoomApprovalState::Pending { tx };
                    }
                }
            }
            self.done.notify_waiters();
        }
    }
}

fn prune_terminal_room_approvals(
    map: &mut HashMap<(OrgId, RoomId, DecisionCardId), PendingRoomApprovalEntry>,
) {
    if map.len() <= MAX_TRACKED_ROOM_APPROVALS {
        return;
    }
    let excess = map.len() - MAX_TRACKED_ROOM_APPROVALS;
    let mut terminal_keys: Vec<((OrgId, RoomId, DecisionCardId), std::time::Instant)> = map
        .iter()
        .filter(|(_, entry)| {
            entry.dropped
                && matches!(
                    entry.state,
                    RoomApprovalState::Resolved | RoomApprovalState::Cancelled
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
struct ActiveRoomTurnControl {
    turn_id: RoomTurnId,
    provider: Option<Arc<dyn HarnessProvider>>,
    interrupt_flag: Arc<AtomicBool>,
    interrupt_reason: Arc<StdMutex<Option<String>>>,
    wait_notify: Arc<Notify>,
    cancel_notify: Arc<Notify>,
    token_id: Arc<StdMutex<Option<CredentialId>>>,
    performed_room_action: Arc<AtomicBool>,
    auth: AuthService,
    backend: Arc<dyn OwnerBackend>,
    ai_service: WorkspaceAiService,
}

struct RoomSlotGuard {
    slots: Arc<StdMutex<HashSet<(OrgId, RoomId)>>>,
    key: (OrgId, RoomId),
    released: bool,
}

impl RoomSlotGuard {
    fn release(&mut self) {
        if !self.released {
            let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
            slots.remove(&self.key);
            self.released = true;
        }
    }
}

impl Drop for RoomSlotGuard {
    fn drop(&mut self) {
        self.release();
    }
}

struct ActiveRoomTurnGuard {
    active: Arc<StdMutex<HashMap<(OrgId, RoomId), ActiveRoomTurnControl>>>,
    key: (OrgId, RoomId),
}

impl Drop for ActiveRoomTurnGuard {
    fn drop(&mut self) {
        let mut map = self.active.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(&self.key);
    }
}

struct EphemeralCommsTokenGuard {
    auth: AuthService,
    token_id: Option<CredentialId>,
}

impl EphemeralCommsTokenGuard {
    fn new(auth: AuthService, token_id: CredentialId) -> Self {
        Self {
            auth,
            token_id: Some(token_id),
        }
    }

    async fn revoke_now(&mut self) {
        if let Some(id) = self.token_id.take() {
            let _ = self.auth.revoke_worker_token(&id).await;
        }
    }
}

impl Drop for EphemeralCommsTokenGuard {
    fn drop(&mut self) {
        if let Some(id) = self.token_id.take() {
            let auth = self.auth.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = auth.revoke_worker_token(&id).await;
                });
            }
        }
    }
}

type RoomEventLocks = Arc<StdMutex<HashMap<(OrgId, RoomId), Weak<tokio::sync::Mutex<()>>>>>;
type OrgCommsBusMap = HashMap<OrgId, broadcast::Sender<CommsStreamEvent>>;

/// Pruned per-organization broadcast subscription for live comms room SSE streams.
///
/// When the last live subscriber for an organization drops, its channel entry is removed
/// from `org_buses` so high-throughput streaming in one org never lags another org and idle
/// org entries do not accumulate unboundedly.
pub struct CommsOrgBusSubscription {
    buses: Weak<StdMutex<OrgCommsBusMap>>,
    org_id: OrgId,
    rx: Option<broadcast::Receiver<CommsStreamEvent>>,
}

impl CommsOrgBusSubscription {
    pub async fn recv(&mut self) -> Result<CommsStreamEvent, broadcast::error::RecvError> {
        match self.rx.as_mut() {
            Some(rx) => rx.recv().await,
            None => Err(broadcast::error::RecvError::Closed),
        }
    }
}

impl Drop for CommsOrgBusSubscription {
    fn drop(&mut self) {
        let _ = self.rx.take();
        let Some(buses) = self.buses.upgrade() else {
            return;
        };
        let mut map = buses.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(tx) = map.get(&self.org_id)
            && tx.receiver_count() == 0
        {
            map.remove(&self.org_id);
        }
    }
}

struct RoomEventLockGuard {
    locks: RoomEventLocks,
    key: (OrgId, RoomId),
}

impl Drop for RoomEventLockGuard {
    fn drop(&mut self) {
        let mut locks = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        if locks
            .get(&self.key)
            .is_some_and(|weak| weak.strong_count() == 0)
        {
            locks.remove(&self.key);
        }
    }
}

enum RecheckOutcome {
    Resume,
    ScheduleLeaseWake(Duration),
    ScheduleRetryWake,
    Exit,
}

#[derive(Debug)]
enum DeliveryAttemptOutcome {
    Delivered,
    CleanSkip(&'static str),
    DeliveryBlocked(&'static str),
    RetryableError(OwnerError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommsApprovalDeliveryOutcome {
    Delivered,
    PendingOwnerReconcile,
    DeferredTransient,
    TurnInactive,
    LeaseError,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedApprovalResolution {
    approved: bool,
    resolution: String,
    reason: Option<String>,
}

fn approval_outcome_from_recorded_event(
    approved: bool,
    latest: &RecordedApprovalResolution,
) -> CommsApprovalDeliveryOutcome {
    if approved && !latest.approved && latest.resolution == "cancelled" {
        if latest.reason.as_deref() == Some("unable to confirm comms turn lease") {
            CommsApprovalDeliveryOutcome::LeaseError
        } else {
            CommsApprovalDeliveryOutcome::TurnInactive
        }
    } else {
        CommsApprovalDeliveryOutcome::Delivered
    }
}

fn classify_delivery_error(err: OwnerError) -> DeliveryAttemptOutcome {
    match err {
        OwnerError::NotFound(reason) => DeliveryAttemptOutcome::CleanSkip(reason),
        OwnerError::Conflict(msg)
            if msg == COMMS_ERR_ROOM_CLOSED || msg == COMMS_ERR_ESCALATION_CARD_MISMATCH =>
        {
            DeliveryAttemptOutcome::CleanSkip(msg)
        }
        OwnerError::Conflict(msg) if msg == OWNER_ERR_TRANSIENT_DB_CONFLICT => {
            DeliveryAttemptOutcome::RetryableError(err)
        }
        OwnerError::Conflict(msg) => DeliveryAttemptOutcome::DeliveryBlocked(msg),
        OwnerError::Internal | OwnerError::ServiceUnavailable(_) => {
            DeliveryAttemptOutcome::RetryableError(err)
        }
        OwnerError::BadRequest(msg)
        | OwnerError::Forbidden(msg)
        | OwnerError::Unauthorized(msg) => DeliveryAttemptOutcome::DeliveryBlocked(msg),
    }
}

struct PendingLeaseWake {
    deadline: tokio::time::Instant,
    generation: u64,
    cancel: Arc<Notify>,
    claim_retry_attempt: u8,
}

/// Async multi-agent room coordinator driving `@mention` turns, approval-gated `ApprovalRequired`
/// harness execution, turn-budget auto-pausing, Decision Inbox escalations/approvals, and SSE fan-out.
#[derive(Clone)]
pub struct CommsRuntimeEngine {
    org_buses: Arc<StdMutex<OrgCommsBusMap>>,
    stream_permits: Arc<Semaphore>,
    room_slots: Arc<StdMutex<HashSet<(OrgId, RoomId)>>>,
    pending_lease_wakes: Arc<StdMutex<HashMap<(OrgId, RoomId), PendingLeaseWake>>>,
    next_lease_wake_generation: Arc<AtomicU64>,
    active_turns: Arc<StdMutex<HashMap<(OrgId, RoomId), ActiveRoomTurnControl>>>,
    pending_inbox_approvals: PendingInboxApprovalsMap,
    pending_room_approvals: PendingRoomApprovalsMap,
    room_event_locks: RoomEventLocks,
    shutting_down: Arc<AtomicBool>,
    shutdown_notify: Arc<Notify>,
    claims: tokio::sync::watch::Sender<()>,
    turn_timeout: Duration,
    approval_timeout: Option<Duration>,
    orphan_running_grace: Duration,
    lease_wake_retry_base_delay: Duration,
    #[cfg(test)]
    test_fail_wake_get_comms_room_remaining: Arc<StdMutex<usize>>,
    #[cfg(test)]
    test_fail_wake_list_comms_turns_remaining: Arc<StdMutex<usize>>,
    #[cfg(test)]
    test_fail_claim_next_turn_remaining: Arc<StdMutex<usize>>,
    #[cfg(test)]
    test_fail_approval_list_comms_turns_skip: Arc<StdMutex<usize>>,
    #[cfg(test)]
    test_fail_approval_list_comms_turns_remaining: Arc<StdMutex<usize>>,
    #[cfg(test)]
    test_fail_latest_approval_event_remaining: Arc<StdMutex<usize>>,
    #[cfg(test)]
    test_fail_record_approval_resolved_remaining: Arc<StdMutex<usize>>,
    #[cfg(test)]
    test_fail_after_commit_approval_resolved_remaining: Arc<StdMutex<usize>>,
    #[cfg(test)]
    test_fail_renew_lease_skip: Arc<StdMutex<usize>>,
    #[cfg(test)]
    test_fail_renew_lease_remaining: Arc<StdMutex<usize>>,
    #[cfg(test)]
    test_wake_get_comms_room_calls: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    test_wake_list_comms_turns_calls: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    test_claim_next_turn_calls: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    test_renew_lease_calls: Arc<std::sync::atomic::AtomicUsize>,
}

impl fmt::Debug for CommsRuntimeEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommsRuntimeEngine")
            .field("turn_timeout", &self.turn_timeout)
            .field("approval_timeout", &self.approval_timeout)
            .field("orphan_running_grace", &self.orphan_running_grace)
            .field(
                "lease_wake_retry_base_delay",
                &self.lease_wake_retry_base_delay,
            )
            .finish()
    }
}

impl Default for CommsRuntimeEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl CommsRuntimeEngine {
    pub fn new() -> Self {
        Self {
            org_buses: Arc::new(StdMutex::new(HashMap::new())),
            stream_permits: Arc::new(Semaphore::new(DEFAULT_MAX_COMMS_STREAMS)),
            room_slots: Arc::new(StdMutex::new(HashSet::new())),
            pending_lease_wakes: Arc::new(StdMutex::new(HashMap::new())),
            next_lease_wake_generation: Arc::new(AtomicU64::new(0)),
            active_turns: Arc::new(StdMutex::new(HashMap::new())),
            pending_inbox_approvals: Arc::new(StdMutex::new(HashMap::new())),
            pending_room_approvals: Arc::new(StdMutex::new(HashMap::new())),
            room_event_locks: Arc::new(StdMutex::new(HashMap::new())),
            shutting_down: Arc::new(AtomicBool::new(false)),
            shutdown_notify: Arc::new(Notify::new()),
            claims: tokio::sync::watch::Sender::new(()),
            turn_timeout: DEFAULT_ROOM_TURN_TIMEOUT,
            approval_timeout: None,
            orphan_running_grace: ORPHAN_RUNNING_TURN_GRACE,
            lease_wake_retry_base_delay: DEFAULT_LEASE_WAKE_RETRY_BASE_DELAY,
            #[cfg(test)]
            test_fail_wake_get_comms_room_remaining: Arc::new(StdMutex::new(0)),
            #[cfg(test)]
            test_fail_wake_list_comms_turns_remaining: Arc::new(StdMutex::new(0)),
            #[cfg(test)]
            test_fail_claim_next_turn_remaining: Arc::new(StdMutex::new(0)),
            #[cfg(test)]
            test_fail_approval_list_comms_turns_skip: Arc::new(StdMutex::new(0)),
            #[cfg(test)]
            test_fail_approval_list_comms_turns_remaining: Arc::new(StdMutex::new(0)),
            #[cfg(test)]
            test_fail_latest_approval_event_remaining: Arc::new(StdMutex::new(0)),
            #[cfg(test)]
            test_fail_record_approval_resolved_remaining: Arc::new(StdMutex::new(0)),
            #[cfg(test)]
            test_fail_after_commit_approval_resolved_remaining: Arc::new(StdMutex::new(0)),
            #[cfg(test)]
            test_fail_renew_lease_skip: Arc::new(StdMutex::new(0)),
            #[cfg(test)]
            test_fail_renew_lease_remaining: Arc::new(StdMutex::new(0)),
            #[cfg(test)]
            test_wake_get_comms_room_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            #[cfg(test)]
            test_wake_list_comms_turns_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            #[cfg(test)]
            test_claim_next_turn_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            #[cfg(test)]
            test_renew_lease_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    pub fn with_turn_timeout(mut self, timeout: Duration) -> Self {
        self.turn_timeout = timeout.max(Duration::from_millis(50));
        self
    }

    pub fn with_approval_timeout(mut self, timeout: Duration) -> Self {
        self.approval_timeout = Some(timeout.max(Duration::from_millis(25)));
        self
    }

    pub fn with_orphan_running_grace(mut self, grace: Duration) -> Self {
        self.orphan_running_grace = grace;
        self
    }

    pub fn with_lease_wake_retry_base_delay(mut self, base_delay: Duration) -> Self {
        self.lease_wake_retry_base_delay =
            base_delay.clamp(Duration::from_millis(10), MAX_LEASE_WAKE_RETRY_DELAY);
        self
    }

    fn lease_duration(&self) -> Duration {
        self.turn_timeout.saturating_add(self.orphan_running_grace)
    }

    fn lease_wake_retry_delay(&self, retry_attempt: u8) -> Duration {
        let shift = retry_attempt.saturating_sub(1).min(5);
        let factor = 1u32 << shift;
        self.lease_wake_retry_base_delay
            .saturating_mul(factor)
            .min(MAX_LEASE_WAKE_RETRY_DELAY)
    }

    async fn load_comms_room_for_wake(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Option<CommsRoomRecord>, OwnerError> {
        #[cfg(test)]
        {
            self.test_wake_get_comms_room_calls
                .fetch_add(1, Ordering::SeqCst);
            let mut rem = self
                .test_fail_wake_get_comms_room_remaining
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if *rem > 0 {
                *rem -= 1;
                return Err(OwnerError::Internal);
            }
        }
        backend.get_comms_room(org_id, room_id).await
    }

    async fn list_comms_turns_for_wake(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Vec<CommsTurnRecord>, OwnerError> {
        #[cfg(test)]
        {
            self.test_wake_list_comms_turns_calls
                .fetch_add(1, Ordering::SeqCst);
            let mut rem = self
                .test_fail_wake_list_comms_turns_remaining
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if *rem > 0 {
                *rem -= 1;
                return Err(OwnerError::Internal);
            }
        }
        backend.list_comms_turns(org_id, room_id).await
    }

    async fn list_comms_turns_for_approval_guard(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Vec<CommsTurnRecord>, OwnerError> {
        #[cfg(test)]
        {
            let mut skip = self
                .test_fail_approval_list_comms_turns_skip
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if *skip > 0 {
                *skip -= 1;
            } else {
                let mut rem = self
                    .test_fail_approval_list_comms_turns_remaining
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if *rem > 0 {
                    *rem -= 1;
                    return Err(OwnerError::ServiceUnavailable(
                        "injected transient list_comms_turns error",
                    ));
                }
            }
        }
        backend.list_comms_turns(org_id, room_id).await
    }

    /// Renews a comms turn lease with bounded retries on transient backend errors (up to 3
    /// attempts with 50ms / 150ms backoff).
    ///
    /// Returns:
    /// - `Ok(true)` when lease renewal succeeded.
    /// - `Ok(false)` immediately (no retry) when the backend confirmed lease loss.
    /// - `Err(err)` if all retry attempts failed with a backend error.
    async fn renew_comms_turn_lease_with_retry(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
        lease: ChronoDuration,
    ) -> Result<bool, OwnerError> {
        const RETRY_BACKOFFS_MS: [Option<u64>; 3] = [Some(50), Some(150), None];
        for (attempt, backoff_ms) in RETRY_BACKOFFS_MS.into_iter().enumerate() {
            let res = {
                #[cfg(test)]
                {
                    self.test_renew_lease_calls.fetch_add(1, Ordering::SeqCst);
                    let injected = {
                        let mut skip = self
                            .test_fail_renew_lease_skip
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        if *skip > 0 {
                            *skip -= 1;
                            false
                        } else {
                            let mut rem = self
                                .test_fail_renew_lease_remaining
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            if *rem > 0 {
                                *rem -= 1;
                                true
                            } else {
                                false
                            }
                        }
                    };
                    if injected {
                        Err(OwnerError::ServiceUnavailable(
                            "injected transient renew_comms_turn_lease error",
                        ))
                    } else {
                        backend
                            .renew_comms_turn_lease(org_id, room_id, turn_id, lease)
                            .await
                    }
                }
                #[cfg(not(test))]
                {
                    backend
                        .renew_comms_turn_lease(org_id, room_id, turn_id, lease)
                        .await
                }
            };
            match res {
                Ok(renewed) => return Ok(renewed),
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        room_id = %room_id,
                        turn_id = %turn_id,
                        attempt = attempt + 1,
                        error = ?err,
                        "transient error renewing comms turn lease"
                    );
                    let Some(delay_ms) = backoff_ms else {
                        return Err(err);
                    };
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
            }
        }
        Err(OwnerError::ServiceUnavailable(
            "failed to renew comms turn lease",
        ))
    }

    async fn claim_next_queued_comms_turn_for_worker(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<ClaimNextCommsTurnResult, OwnerError> {
        #[cfg(test)]
        {
            self.test_claim_next_turn_calls
                .fetch_add(1, Ordering::SeqCst);
            let mut rem = self
                .test_fail_claim_next_turn_remaining
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if *rem > 0 {
                *rem -= 1;
                return Err(OwnerError::Conflict("simulated transient claim conflict"));
            }
        }
        let lease =
            ChronoDuration::from_std(self.lease_duration()).map_err(|_| OwnerError::Internal)?;
        backend
            .claim_next_queued_comms_turn_with_lease(org_id, room_id, Some(lease))
            .await
    }

    pub fn subscribe_org(&self, org_id: &OrgId) -> CommsOrgBusSubscription {
        let rx = {
            let mut map = self.org_buses.lock().unwrap_or_else(|e| e.into_inner());
            let sender = map
                .entry(org_id.clone())
                .or_insert_with(|| broadcast::channel(COMMS_ORG_BUS_CAPACITY).0);
            sender.subscribe()
        };
        CommsOrgBusSubscription {
            buses: Arc::downgrade(&self.org_buses),
            org_id: org_id.clone(),
            rx: Some(rx),
        }
    }

    pub fn active_room_event_lock_count(&self) -> usize {
        self.room_event_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn active_org_bus_count(&self) -> usize {
        self.org_buses
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn active_room_slot_count(&self) -> usize {
        self.room_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn pending_lease_wake_count(&self) -> usize {
        self.pending_lease_wakes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn try_acquire_stream_permit(&self) -> Result<OwnedSemaphorePermit, OwnerError> {
        Arc::clone(&self.stream_permits)
            .try_acquire_owned()
            .map_err(|_| OwnerError::ServiceUnavailable("live comms stream capacity exceeded"))
    }

    pub fn publish_event(&self, ev: CommsStreamEvent) {
        let sender = {
            let map = self.org_buses.lock().unwrap_or_else(|e| e.into_inner());
            map.get(&ev.org_id).cloned()
        };
        if let Some(tx) = sender {
            let _ = tx.send(ev);
        }
    }

    pub(crate) async fn drain_claims(&self) {
        self.claims.closed().await;
    }

    pub fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        self.shutdown_notify.notify_waiters();
        let controls: Vec<ActiveRoomTurnControl> = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.values().cloned().collect()
        };
        for ctrl in controls {
            ctrl.interrupt_flag.store(true, Ordering::SeqCst);
            if let Ok(mut reason) = ctrl.interrupt_reason.lock() {
                *reason = Some("Server shutting down".to_string());
            }
            ctrl.wait_notify.notify_one();
            ctrl.wait_notify.notify_waiters();
            ctrl.cancel_notify.notify_one();
            ctrl.cancel_notify.notify_waiters();
            let active_token = ctrl
                .token_id
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(tid) = active_token
                && let Ok(handle) = tokio::runtime::Handle::try_current()
            {
                let auth = ctrl.auth.clone();
                handle.spawn(async move {
                    let _ = auth.revoke_worker_token(&tid).await;
                });
            }
        }
    }

    /// Requests interruption of the currently running turn in `(org_id, room_id)`, if any.
    /// When `exclude_turn_id` matches the active turn (e.g. a worker closing or escalating the
    /// room from inside its own active turn), interruption is skipped so the calling turn
    /// finishes cleanly instead of self-interrupting mid-MCP response.
    pub async fn interrupt_room_turn(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        reason: &str,
        exclude_turn_id: Option<&RoomTurnId>,
    ) -> bool {
        self.interrupt_room_turn_filtered(org_id, room_id, reason, exclude_turn_id, None)
            .await
    }

    /// Requests interruption of the active turn in `(org_id, room_id)` ONLY if its turn ID
    /// strictly equals `only_turn_id` (preventing a stale lease-loss heartbeat for `T1` from
    /// ever interrupting a newly started turn `T2`).
    async fn interrupt_room_turn_if_active_turn_matches(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        only_turn_id: &RoomTurnId,
        reason: &str,
    ) -> bool {
        self.interrupt_room_turn_filtered(org_id, room_id, reason, None, Some(only_turn_id))
            .await
    }

    async fn interrupt_room_turn_filtered(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        reason: &str,
        exclude_turn_id: Option<&RoomTurnId>,
        only_turn_id: Option<&RoomTurnId>,
    ) -> bool {
        let ctrl = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.get(&(org_id.clone(), room_id.clone())).cloned()
        };
        let Some(ctrl) = ctrl else {
            return false;
        };
        if exclude_turn_id.is_some_and(|excl| &ctrl.turn_id == excl) {
            return false;
        }
        if only_turn_id.is_some_and(|only| &ctrl.turn_id != only) {
            return false;
        }
        // FIRST: mark turn interrupted before touching cancellation notifiers or worker tokens.
        ctrl.interrupt_flag.store(true, Ordering::SeqCst);
        if let Ok(mut r) = ctrl.interrupt_reason.lock() {
            *r = Some(reason.to_string());
        }
        // SECOND: atomically claim/drain and cancel all pending room/inbox approvals BEFORE
        // signalling `cancel_notify` or revoking the worker token (which can cause the provider
        // future to drop `PendingChatApproval` early).
        self.cancel_pending_room_approvals(
            ctrl.backend.as_ref(),
            &ctrl.ai_service,
            org_id,
            room_id,
            "cancelled",
            reason,
            exclude_turn_id,
            only_turn_id,
        )
        .await;
        ctrl.wait_notify.notify_one();
        ctrl.wait_notify.notify_waiters();
        ctrl.cancel_notify.notify_one();
        ctrl.cancel_notify.notify_waiters();
        let active_token = ctrl
            .token_id
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(tid) = active_token {
            let _ = ctrl.auth.revoke_worker_token(&tid).await;
        }
        if let Some(provider) = ctrl.provider
            && let Ok(chat_sid) = ChatSessionId::new(room_id.as_str())
            && let Ok(chat_tid) = ChatTurnId::new(ctrl.turn_id.as_str())
        {
            let _ = provider.interrupt_turn(&chat_sid, &chat_tid, reason).await;
        }
        // Defensive second pass for any approval inserted concurrently on the interrupt boundary.
        self.cancel_pending_room_approvals(
            ctrl.backend.as_ref(),
            &ctrl.ai_service,
            org_id,
            room_id,
            "cancelled",
            reason,
            exclude_turn_id,
            only_turn_id,
        )
        .await;
        true
    }

    #[allow(clippy::too_many_arguments)]
    async fn cancel_pending_room_approvals(
        &self,
        backend: &dyn OwnerBackend,
        ai_service: &WorkspaceAiService,
        org_id: &OrgId,
        room_id: &RoomId,
        resolution: &str,
        reason: &str,
        exclude_turn_id: Option<&RoomTurnId>,
        only_turn_id: Option<&RoomTurnId>,
    ) {
        let room_card_ids: Vec<(DecisionCardId, RoomTurnId, AgentId)> = {
            let map = self
                .pending_room_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.iter()
                .filter(|((o, r, _), entry)| {
                    o == org_id
                        && r == room_id
                        && exclude_turn_id.is_none_or(|excl| &entry.turn_id != excl)
                        && only_turn_id.is_none_or(|only| &entry.turn_id == only)
                        && matches!(
                            entry.state,
                            RoomApprovalState::Pending { .. } | RoomApprovalState::Resolving { .. }
                        )
                })
                .map(|((_, _, cid), entry)| {
                    (
                        cid.clone(),
                        entry.turn_id.clone(),
                        entry.target_agent_id.clone(),
                    )
                })
                .collect()
        };
        for (card_id, turn_id, agent_id) in room_card_ids {
            let _ = self
                .cancel_single_comms_approval(
                    backend,
                    ai_service,
                    org_id,
                    room_id,
                    Some(&turn_id),
                    Some(&agent_id),
                    &card_id,
                    resolution,
                    reason,
                )
                .await;
        }

        let inbox_card_ids: Vec<(DecisionCardId, RoomTurnId, AgentId)> = {
            let map = self
                .pending_inbox_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.iter()
                .filter(|((o, _), entry)| {
                    o == org_id
                        && entry.room_id == *room_id
                        && exclude_turn_id.is_none_or(|excl| &entry.turn_id != excl)
                        && only_turn_id.is_none_or(|only| &entry.turn_id == only)
                })
                .map(|((_, cid), entry)| {
                    (
                        cid.clone(),
                        entry.turn_id.clone(),
                        entry.target_agent_id.clone(),
                    )
                })
                .collect()
        };
        for (card_id, turn_id, agent_id) in inbox_card_ids {
            let _ = self
                .cancel_single_comms_approval(
                    backend,
                    ai_service,
                    org_id,
                    room_id,
                    Some(&turn_id),
                    Some(&agent_id),
                    &card_id,
                    resolution,
                    reason,
                )
                .await;
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn cancel_orphaned_pending_comms_approval_cards_for_turn(
        &self,
        backend: &dyn OwnerBackend,
        ai_service: &WorkspaceAiService,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
        target_agent_id: &AgentId,
        reason: &str,
        reconcile_unresolved_events: bool,
    ) {
        const RETRY_BACKOFFS_MS: [Option<u64>; 3] = [Some(50), Some(150), None];
        let mut pending_cards = None;
        for (attempt, backoff_ms) in RETRY_BACKOFFS_MS.into_iter().enumerate() {
            match backend
                .list_pending_comms_approval_cards_for_turn(org_id, room_id, turn_id)
                .await
            {
                Ok(cards) => {
                    pending_cards = Some(cards);
                    break;
                }
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        room_id = %room_id,
                        turn_id = %turn_id,
                        attempt = attempt + 1,
                        error = ?err,
                        "failed listing orphaned pending comms approval cards for turn"
                    );
                    if let Some(delay_ms) = backoff_ms {
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    }
                }
            }
        }
        if let Some(pending_cards) = pending_cards {
            for record in pending_cards {
                if !record.card.is_pending() {
                    continue;
                }
                for (attempt, backoff_ms) in RETRY_BACKOFFS_MS.into_iter().enumerate() {
                    match self
                        .cancel_single_comms_approval(
                            backend,
                            ai_service,
                            org_id,
                            room_id,
                            Some(turn_id),
                            Some(target_agent_id),
                            record.card.id(),
                            "cancelled",
                            reason,
                        )
                        .await
                    {
                        CancelApprovalOutcome::Cancelled
                        | CancelApprovalOutcome::AlreadyResolved => {
                            break;
                        }
                        CancelApprovalOutcome::Failed => {
                            tracing::warn!(
                                org_id = %org_id,
                                room_id = %room_id,
                                turn_id = %turn_id,
                                card_id = %record.card.id(),
                                attempt = attempt + 1,
                                "failed cancelling orphaned pending comms approval card for turn"
                            );
                            if let Some(delay_ms) = backoff_ms {
                                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                            }
                        }
                    }
                }
            }
        }

        if !reconcile_unresolved_events {
            return;
        }

        let mut turn_approval_events = None;
        for (attempt, backoff_ms) in RETRY_BACKOFFS_MS.into_iter().enumerate() {
            match backend
                .list_comms_turn_events_by_type(org_id, room_id, turn_id, "approval_requested")
                .await
            {
                Ok(events) => {
                    turn_approval_events = Some(events);
                    break;
                }
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        room_id = %room_id,
                        turn_id = %turn_id,
                        attempt = attempt + 1,
                        error = ?err,
                        "failed listing turn approval_requested events while reconciling unresolved approval requests for turn"
                    );
                    if let Some(delay_ms) = backoff_ms {
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    }
                }
            }
        }
        let Some(turn_approval_events) = turn_approval_events else {
            return;
        };
        let mut seen_cards = HashSet::new();
        for ev in turn_approval_events {
            if ev.turn_id.as_ref() != Some(turn_id) || ev.event_type != "approval_requested" {
                continue;
            }
            let Some(card_id) = ev
                .payload_json
                .get("decision_card_id")
                .and_then(Value::as_str)
                .and_then(|raw| DecisionCardId::new(raw).ok())
            else {
                continue;
            };
            if !seen_cards.insert(card_id.clone()) {
                continue;
            }
            self.record_approval_resolved_with_retry(
                backend,
                org_id,
                room_id,
                Some(turn_id.clone()),
                Some(target_agent_id.clone()),
                &card_id,
                false,
                "cancelled",
                Some("comms turn failed before approval delivery".to_string()),
                false,
                false,
            )
            .await;
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn cancel_single_comms_approval(
        &self,
        backend: &dyn OwnerBackend,
        ai_service: &WorkspaceAiService,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: Option<&RoomTurnId>,
        target_agent_id: Option<&AgentId>,
        decision_card_id: &DecisionCardId,
        resolution: &str,
        reason: &str,
    ) -> CancelApprovalOutcome {
        let (redacted_reason, _) = ai_service.redact_text(reason);
        let clean_reason = truncate_utf8(redacted_reason.replace('\0', "").trim(), 256);
        let safe_reason = (!clean_reason.is_empty()).then_some(clean_reason.clone());

        // 1. Handle room-scoped live approvals atomically, awaiting any in-flight `Resolving`.
        let room_key = (org_id.clone(), room_id.clone(), decision_card_id.clone());
        loop {
            enum RoomCancelStep {
                CancelledNow {
                    turn_id: RoomTurnId,
                    target_agent_id: AgentId,
                },
                AlreadyCancelled,
                AlreadyResolved,
                Wait(Arc<Notify>),
                FallthroughDb,
            }
            let step = {
                let mut map = self
                    .pending_room_approvals
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                match map.get_mut(&room_key) {
                    Some(entry) => match &entry.state {
                        RoomApprovalState::Pending { .. } => {
                            entry.state = RoomApprovalState::Cancelled;
                            entry.waiter_claimed_by_owner = true;
                            RoomCancelStep::CancelledNow {
                                turn_id: entry.turn_id.clone(),
                                target_agent_id: entry.target_agent_id.clone(),
                            }
                        }
                        RoomApprovalState::Resolving { done } => {
                            RoomCancelStep::Wait(Arc::clone(done))
                        }
                        RoomApprovalState::Resolved => RoomCancelStep::AlreadyResolved,
                        RoomApprovalState::Cancelled => RoomCancelStep::AlreadyCancelled,
                    },
                    None => RoomCancelStep::FallthroughDb,
                }
            };
            match step {
                RoomCancelStep::CancelledNow {
                    turn_id: entry_turn_id,
                    target_agent_id: entry_agent_id,
                } => {
                    self.record_approval_resolved_with_retry(
                        backend,
                        org_id,
                        room_id,
                        Some(entry_turn_id),
                        Some(entry_agent_id),
                        decision_card_id,
                        false,
                        resolution,
                        safe_reason,
                        true,
                        false,
                    )
                    .await;
                    return CancelApprovalOutcome::Cancelled;
                }
                RoomCancelStep::AlreadyCancelled => return CancelApprovalOutcome::Cancelled,
                RoomCancelStep::AlreadyResolved => return CancelApprovalOutcome::AlreadyResolved,
                RoomCancelStep::Wait(done) => {
                    let notified = done.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    let still_resolving = {
                        let map = self
                            .pending_room_approvals
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        map.get(&room_key).is_some_and(|e| {
                            matches!(
                                &e.state,
                                RoomApprovalState::Resolving { done: cur }
                                    if Arc::ptr_eq(cur, &done)
                            )
                        })
                    };
                    if still_resolving {
                        notified.await;
                    }
                }
                RoomCancelStep::FallthroughDb => break,
            }
        }

        // 2. Decision-Inbox-backed approval: atomically resolve the pending card via DB CAS.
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
            operator_id: "system:comms-runtime".to_string(),
        };
        let outcome = match backend
            .resolve_decision_card_atomic(org_id, decision_card_id, &input)
            .await
        {
            Ok(_) => CancelApprovalOutcome::Cancelled,
            Err(OwnerError::Conflict(DECISION_CARD_ALREADY_RESOLVED_ERR)) => {
                CancelApprovalOutcome::AlreadyResolved
            }
            Err(_) => CancelApprovalOutcome::Failed,
        };
        if outcome == CancelApprovalOutcome::Cancelled {
            let removed = {
                let mut map = self
                    .pending_inbox_approvals
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                map.remove(&(org_id.clone(), decision_card_id.clone()))
            };
            let ev_turn_id = removed
                .as_ref()
                .map(|e| e.turn_id.clone())
                .or_else(|| turn_id.cloned());
            let ev_agent_id = removed
                .as_ref()
                .map(|e| e.target_agent_id.clone())
                .or_else(|| target_agent_id.cloned());
            // Because we won the DB CAS (`resolve_decision_card_atomic` succeeded), emit
            // `approval_resolved` even if `PendingChatApproval` was already dropped early,
            // guarding against duplicates via persisted event check and retrying transient errors.
            self.record_approval_resolved_with_retry(
                backend,
                org_id,
                room_id,
                ev_turn_id,
                ev_agent_id,
                decision_card_id,
                false,
                resolution,
                safe_reason,
                true,
                false,
            )
            .await;
        }
        outcome
    }

    /// Recovers stale `running` comms turns after a server restart and restarts drainers for
    /// active rooms with `queued` turns.
    pub async fn recover_stale_turns(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
    ) -> Result<usize, OwnerError> {
        let backend = owner.backend();
        let active = backend.list_active_comms_turns().await?;
        let mut recovered = 0usize;
        let mut rooms_to_wake: Vec<(OrgId, RoomId)> = Vec::new();
        let mut seen: HashSet<(OrgId, RoomId)> = HashSet::new();

        for turn in active {
            let key = (turn.org_id.clone(), turn.room_id.clone());
            match turn.status {
                CommsTurnStatus::Running => {
                    let is_local = {
                        let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
                        map.get(&key).is_some_and(|c| c.turn_id == turn.id)
                    };
                    if is_local {
                        continue;
                    }
                    if self
                        .finish_turn_with_reconcile(
                            backend.as_ref(),
                            ai_service,
                            &turn.org_id,
                            &turn.room_id,
                            &turn,
                            CommsTurnStatus::Interrupted,
                            Some("Interrupted by server restart".to_string()),
                            "turn_interrupted",
                            true,
                        )
                        .await
                    {
                        recovered += 1;
                    }
                    if seen.insert(key.clone()) {
                        rooms_to_wake.push(key);
                    }
                }
                CommsTurnStatus::Queued if seen.insert(key.clone()) => {
                    rooms_to_wake.push(key);
                }
                _ => {}
            }
        }

        for (org_id, room_id) in rooms_to_wake {
            match backend.get_comms_room(&org_id, &room_id).await {
                Ok(Some(room)) if room.status == CommsRoomStatus::Active => {}
                Ok(_) => continue,
                Err(err) => {
                    tracing::warn!(%org_id, %room_id, error = ?err, "deferring room recovery to worker");
                }
            }
            self.ensure_room_worker(
                owner.clone(),
                auth.clone(),
                ai_service.clone(),
                chat_runtime.clone(),
                hosts.clone(),
                org_id,
                room_id,
            );
        }

        Ok(recovered)
    }

    // -----------------------------------------------------------------------
    // Owner Operations (`/api/v1/comms/*`)
    // -----------------------------------------------------------------------

    pub async fn list_rooms(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        status: Option<CommsRoomStatus>,
        limit: Option<usize>,
    ) -> Result<CommsRoomListResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Ok(CommsRoomListResponse {
                org_id: None,
                rooms: Vec::new(),
            });
        };
        let limit = limit
            .unwrap_or(DEFAULT_ROOM_LIST_LIMIT)
            .clamp(1, MAX_ROOM_LIST_LIMIT);
        let summaries =
            Self::room_snapshot(owner.backend().as_ref(), &org_id, status, limit).await?;
        Ok(CommsRoomListResponse {
            org_id: Some(org_id),
            rooms: summaries,
        })
    }

    /// A stream can refresh a lagged snapshot without retaining the runtime's broadcast senders.
    pub(super) async fn room_snapshot(
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        status: Option<CommsRoomStatus>,
        limit: usize,
    ) -> Result<Vec<CommsRoomSummary>, OwnerError> {
        let rooms = backend
            .list_comms_rooms_for_org(org_id, status, limit)
            .await?;
        Self::summarize_rooms(backend, org_id, &rooms).await
    }

    pub async fn get_room_detail(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        room_id: &RoomId,
    ) -> Result<CommsRoomDetailResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        self.load_room_detail(owner.backend().as_ref(), &org_id, room_id)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_room_as_owner(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        req: CreateCommsRoomRequest,
    ) -> Result<CommsRoomDetailResponse, OwnerError> {
        let org_id = owner.resolve_required_org(req.org_id.as_ref()).await?;
        let title = redact_and_validate_title(ai_service, &req.title)?;
        let topic = match req.topic.as_deref() {
            Some(raw) => redact_and_validate_topic(ai_service, raw)?,
            None => String::new(),
        };
        let turn_limit = match req.turn_limit {
            Some(lim) => validate_comms_turn_limit(lim).map_err(map_comms_err)?,
            None => DEFAULT_COMMS_ROOM_TURN_LIMIT,
        };

        let mut participant_ids = Vec::new();
        for pid in &req.participant_agent_ids {
            if !participant_ids.contains(pid) {
                participant_ids.push(pid.clone());
            }
        }
        if participant_ids.is_empty() {
            return Err(OwnerError::BadRequest(
                "participant_agent_ids must include at least one active agent",
            ));
        }

        let backend = owner.backend();
        let agents = backend.list_agents_for_org(&org_id).await?;
        let agent_by_id: HashMap<&AgentId, &Agent> = agents.iter().map(|a| (a.id(), a)).collect();

        let mut teams_seen: HashSet<&TeamId> = HashSet::new();
        for pid in &participant_ids {
            let agent = agent_by_id.get(pid).ok_or(OwnerError::NotFound(
                "participant agent not found in organization",
            ))?;
            if agent.status() != AgentStatus::Active {
                return Err(OwnerError::BadRequest(
                    "all room participants must be active agents",
                ));
            }
            teams_seen.insert(agent.team_id());
        }

        let initial_content = match req.initial_message.as_deref() {
            Some(raw) if !raw.trim().is_empty() => {
                Some(redact_and_validate_message_content(ai_service, raw)?)
            }
            _ => None,
        };
        let mentions = if initial_content.is_some() {
            let deduped =
                validate_comms_mentions(&req.mentioned_agent_ids).map_err(map_comms_err)?;
            for m in &deduped {
                if !participant_ids.contains(m) {
                    return Err(OwnerError::BadRequest(
                        "every mentioned agent must be an active participant in the room",
                    ));
                }
            }
            deduped
        } else {
            if !req.mentioned_agent_ids.is_empty() {
                return Err(OwnerError::BadRequest(
                    "mentioned_agent_ids requires an initial_message",
                ));
            }
            Vec::new()
        };

        let kind = if teams_seen.len() > 1 {
            CommsRoomKind::CrossTeam
        } else {
            CommsRoomKind::IntraTeam
        };
        let now = Utc::now();
        let room_id = RoomId::new(generate_hex_id("room_")?).map_err(|_| OwnerError::Internal)?;
        let room_record = CommsRoomRecord {
            id: room_id.clone(),
            org_id: org_id.clone(),
            title: title.clone(),
            topic: topic.clone(),
            kind,
            status: CommsRoomStatus::Active,
            pause_reason: None,
            created_by_agent_id: None,
            created_by_owner: true,
            parent_chat_session_id: req.parent_chat_session_id.clone(),
            product_id: req.product_id.clone(),
            project_id: req.project_id.clone(),
            ticket_id: req.ticket_id.clone(),
            turn_count: 0,
            turn_limit,
            escalation_card_id: None,
            created_at: now,
            updated_at: now,
            closed_at: None,
        };
        let participants: Vec<CommsParticipantRecord> = participant_ids
            .iter()
            .map(|aid| CommsParticipantRecord {
                room_id: room_id.clone(),
                agent_id: aid.clone(),
                org_id: org_id.clone(),
                invited_by_agent_id: None,
                invited_by_owner: true,
                joined_at: now,
            })
            .collect();

        let (created_room, _) = backend
            .create_comms_room(&NewCommsRoomInput {
                room: room_record,
                participants,
            })
            .await?;

        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                &org_id,
                &room_id,
                None,
                "room_created",
                json!({
                    "room_id": room_id,
                    "title": created_room.title,
                    "topic": created_room.topic,
                    "kind": created_room.kind,
                    "created_by_owner": true,
                    "participant_agent_ids": participant_ids,
                }),
            )
            .await;

        if let Some(content) = initial_content {
            let _ = self
                .post_message_internal(
                    owner,
                    auth,
                    ai_service,
                    chat_runtime,
                    hosts,
                    &org_id,
                    &room_id,
                    CommsMessageSenderKind::Owner,
                    None,
                    None,
                    content,
                    mentions,
                    true,
                )
                .await?;
        }

        self.load_room_detail(backend.as_ref(), &org_id, &room_id)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn post_message_as_owner(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        requested_org_id: Option<&str>,
        room_id: &RoomId,
        req: PostCommsMessageRequest,
    ) -> Result<PostCommsMessageResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let content = validate_comms_message_content(&req.content).map_err(map_comms_err)?;
        let mentions = validate_comms_mentions(&req.mentioned_agent_ids).map_err(map_comms_err)?;
        self.post_message_internal(
            owner,
            auth,
            ai_service,
            chat_runtime,
            hosts,
            &org_id,
            room_id,
            CommsMessageSenderKind::Owner,
            None,
            None,
            content,
            mentions,
            true,
        )
        .await
    }

    pub async fn pause_room_as_owner(
        &self,
        owner: &OwnerService,
        ai_service: &WorkspaceAiService,
        requested_org_id: Option<&str>,
        room_id: &RoomId,
        req: PauseCommsRoomRequest,
    ) -> Result<CommsRoomActionResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let raw_reason = req
            .reason
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Paused by owner");
        let (safe_reason, _) = ai_service.redact_text(raw_reason);
        let reason = safe_reason.chars().take(500).collect::<String>();

        let backend = owner.backend();
        let Some(updated) = backend
            .pause_comms_room(&org_id, room_id, CommsRoomStatus::Paused, &reason, None)
            .await?
        else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let interrupted = self
            .interrupt_room_turn(&org_id, room_id, &reason, None)
            .await;
        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                &org_id,
                room_id,
                None,
                "room_paused",
                json!({
                    "room_id": room_id,
                    "status": updated.status,
                    "pause_reason": updated.pause_reason,
                    "turn_count": updated.turn_count,
                    "turn_limit": updated.turn_limit,
                }),
            )
            .await;

        let summary = self
            .build_single_room_summary(backend.as_ref(), &org_id, &updated)
            .await?;
        Ok(CommsRoomActionResponse {
            room: summary,
            interrupted_active_turn: interrupted,
            cancelled_queued_turns: 0,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn continue_room_as_owner(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        requested_org_id: Option<&str>,
        room_id: &RoomId,
    ) -> Result<CommsRoomActionResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let backend = owner.backend();
        let Some(updated) = backend
            .continue_comms_room(&org_id, room_id, COMMS_ROOM_CONTINUE_TURN_INCREMENT)
            .await?
        else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                &org_id,
                room_id,
                None,
                "room_continued",
                json!({
                    "room_id": room_id,
                    "status": updated.status,
                    "turn_count": updated.turn_count,
                    "turn_limit": updated.turn_limit,
                }),
            )
            .await;

        self.ensure_room_worker(
            owner.clone(),
            auth.clone(),
            ai_service.clone(),
            chat_runtime.clone(),
            hosts.clone(),
            org_id.clone(),
            room_id.clone(),
        );

        let summary = self
            .build_single_room_summary(backend.as_ref(), &org_id, &updated)
            .await?;
        Ok(CommsRoomActionResponse {
            room: summary,
            interrupted_active_turn: false,
            cancelled_queued_turns: 0,
        })
    }

    pub async fn close_room_as_owner(
        &self,
        owner: &OwnerService,
        chat_runtime: &ChatRuntimeEngine,
        requested_org_id: Option<&str>,
        room_id: &RoomId,
    ) -> Result<CommsRoomActionResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let (resp, _) = self
            .close_room_internal(
                owner,
                chat_runtime,
                &org_id,
                room_id,
                "Closed by owner",
                None,
                None,
                None,
            )
            .await?;
        Ok(resp)
    }

    pub async fn invite_participant_as_owner(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        room_id: &RoomId,
        req: InviteCommsParticipantRequest,
    ) -> Result<CommsParticipantItem, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let backend = owner.backend();
        let Some(_room) = backend.get_comms_room(&org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let agents = backend.list_agents_for_org(&org_id).await?;
        let teams = backend.list_teams_for_org(&org_id).await?;
        let invitee = agents
            .iter()
            .find(|a| a.id() == &req.agent_id)
            .ok_or(OwnerError::NotFound("agent not found in organization"))?;
        if invitee.status() != AgentStatus::Active {
            return Err(OwnerError::BadRequest(
                "only active agents can be invited to a room",
            ));
        }

        let existing = backend.list_comms_participants(&org_id, room_id).await?;
        let upgrade_to_cross_team = existing.iter().any(|p| {
            agents
                .iter()
                .find(|a| a.id() == &p.agent_id)
                .is_some_and(|a| a.team_id() != invitee.team_id())
        });

        let added = backend
            .add_comms_participant(
                &CommsParticipantRecord {
                    room_id: room_id.clone(),
                    agent_id: req.agent_id.clone(),
                    org_id: org_id.clone(),
                    invited_by_agent_id: None,
                    invited_by_owner: true,
                    joined_at: Utc::now(),
                },
                upgrade_to_cross_team,
            )
            .await?;

        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                &org_id,
                room_id,
                None,
                "participant_invited",
                json!({
                    "room_id": room_id,
                    "agent_id": added.agent_id,
                    "agent_name": invitee.name(),
                    "invited_by_owner": true,
                }),
            )
            .await;

        Ok(format_participant_item(&added, &agents, &teams))
    }

    // -----------------------------------------------------------------------
    // Worker Operations (`/api/v1/worker/comms/*`)
    // -----------------------------------------------------------------------

    pub async fn list_reachable_agents_for_worker(
        &self,
        owner: &OwnerService,
        worker: &WorkerPrincipal,
    ) -> Result<WorkerReachableAgentsResponse, OwnerError> {
        let backend = owner.backend();
        let (roster, teams, _agents) =
            load_org_roster_snapshot(backend.as_ref(), &worker.org_id).await?;
        let requester = roster.agent(&worker.agent_id).ok_or(OwnerError::Forbidden(
            "authenticated agent not found in roster",
        ))?;
        let reachable = roster
            .reachable_agents_for(&worker.agent_id)
            .map_err(map_comms_roster_err)?;
        let team_name_by_id: HashMap<&TeamId, &str> =
            teams.iter().map(|t| (t.id(), t.name())).collect();

        let contacts = reachable
            .into_iter()
            .map(|target| {
                let relationship = if target.team_id() == requester.team_id() {
                    if roster.is_team_lead(target.id()) {
                        "team_lead"
                    } else {
                        "teammate"
                    }
                } else if requester.reports_to() == Some(target.id()) {
                    "direct_manager"
                } else if target.reports_to() == Some(requester.id()) {
                    "direct_report"
                } else if roster.is_team_lead(target.id()) {
                    "other_team_lead"
                } else {
                    "reporting_subtree"
                };
                WorkerReachableAgentItem {
                    agent_id: target.id().clone(),
                    name: target.name().to_string(),
                    role: target.role().to_string(),
                    team_id: target.team_id().clone(),
                    team_name: team_name_by_id
                        .get(target.team_id())
                        .copied()
                        .unwrap_or_else(|| target.team_id().as_str())
                        .to_string(),
                    is_team_lead: roster.is_team_lead(target.id()),
                    relationship: relationship.to_string(),
                }
            })
            .collect();

        Ok(WorkerReachableAgentsResponse {
            requester_agent_id: worker.agent_id.clone(),
            requester_team_id: requester.team_id().clone(),
            is_team_lead: roster.is_team_lead(&worker.agent_id),
            is_executive: roster.is_executive(&worker.agent_id),
            can_open_cross_team_room: roster.can_bridge_cross_team(&worker.agent_id),
            contacts,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn open_room_as_worker(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        worker: &WorkerPrincipal,
        req: WorkerOpenCommsRoomRequest,
    ) -> Result<WorkerOpenCommsRoomResponse, OwnerError> {
        if worker.is_comms_room_scoped() {
            return Err(OwnerError::Forbidden(
                "comms room turn token cannot open new communication rooms",
            ));
        }
        let title = redact_and_validate_title(ai_service, &req.title)?;
        let topic = match req.topic.as_deref() {
            Some(raw) => redact_and_validate_topic(ai_service, raw)?,
            None => String::new(),
        };
        let initial_content =
            redact_and_validate_message_content(ai_service, &req.initial_message)?;
        let mentions = validate_comms_mentions(&req.mentioned_agent_ids).map_err(map_comms_err)?;

        let backend = owner.backend();
        let (roster, teams, agents) =
            load_org_roster_snapshot(backend.as_ref(), &worker.org_id).await?;
        let kind = roster
            .authorize_open_room(&worker.agent_id, &req.participant_agent_ids)
            .map_err(map_comms_roster_err)?;

        // Build deduplicated participant list always starting with creator.
        let mut participant_ids = vec![worker.agent_id.clone()];
        for pid in &req.participant_agent_ids {
            if !participant_ids.contains(pid) {
                participant_ids.push(pid.clone());
            }
        }
        for m in &mentions {
            if !participant_ids.contains(m) {
                return Err(OwnerError::BadRequest(
                    "every mentioned agent must be an active participant in the room",
                ));
            }
        }

        // Bind `parent_chat_session_id` to `worker.chat_session_id` when authenticated with a
        // chat-scoped worker token so a session A token cannot redirect escalations or closing
        // reports to session B, and automatically links back to session A when omitted.
        let parent_chat_session_id = if let Some(ref bound_sid) = worker.chat_session_id {
            if let Some(ref supplied_sid) = req.parent_chat_session_id
                && supplied_sid != bound_sid
            {
                return Err(OwnerError::Forbidden(
                    "chat session token cannot link a comms room to a different chat session",
                ));
            }
            Some(bound_sid.clone())
        } else {
            req.parent_chat_session_id.clone()
        };

        // Validate optional parent chat session belongs to same org and worker agent.
        let parent_chat_session = if let Some(ref parent_sid) = parent_chat_session_id {
            let session = backend
                .get_chat_session(&worker.org_id, parent_sid)
                .await?
                .ok_or(OwnerError::NotFound("parent chat session not found"))?;
            if session.agent_id != worker.agent_id {
                return Err(OwnerError::Forbidden(
                    "cannot link comms room to another agent's chat session",
                ));
            }
            Some(session)
        } else {
            None
        };

        let now = Utc::now();
        let room_id = RoomId::new(generate_hex_id("room_")?).map_err(|_| OwnerError::Internal)?;
        let room_record = CommsRoomRecord {
            id: room_id.clone(),
            org_id: worker.org_id.clone(),
            title: title.clone(),
            topic: topic.clone(),
            kind,
            status: CommsRoomStatus::Active,
            pause_reason: None,
            created_by_agent_id: Some(worker.agent_id.clone()),
            created_by_owner: false,
            parent_chat_session_id: parent_chat_session_id.clone(),
            product_id: req.product_id.clone(),
            project_id: req.project_id.clone(),
            ticket_id: req.ticket_id.clone(),
            turn_count: 0,
            turn_limit: DEFAULT_COMMS_ROOM_TURN_LIMIT,
            escalation_card_id: None,
            created_at: now,
            updated_at: now,
            closed_at: None,
        };
        let participants: Vec<CommsParticipantRecord> = participant_ids
            .iter()
            .map(|aid| CommsParticipantRecord {
                room_id: room_id.clone(),
                agent_id: aid.clone(),
                org_id: worker.org_id.clone(),
                invited_by_agent_id: if aid == &worker.agent_id {
                    None
                } else {
                    Some(worker.agent_id.clone())
                },
                invited_by_owner: false,
                joined_at: now,
            })
            .collect();

        let (created_room, created_participants) = backend
            .create_comms_room(&NewCommsRoomInput {
                room: room_record,
                participants,
            })
            .await?;

        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                &worker.org_id,
                &room_id,
                None,
                "room_created",
                json!({
                    "room_id": room_id,
                    "title": created_room.title,
                    "topic": created_room.topic,
                    "kind": created_room.kind,
                    "created_by_agent_id": worker.agent_id,
                    "created_by_owner": false,
                    "parent_chat_session_id": created_room.parent_chat_session_id,
                    "participant_agent_ids": participant_ids,
                }),
            )
            .await;

        // Emit jump-link telemetry event onto the parent `/chat` session so personal `/chat`
        // renders a compact jump chip to `/comms?room=<id>`.
        let mut parent_chat_linked = false;
        if let Some(parent_session) = parent_chat_session {
            let link_event = ChatTurnEvent::CommsRoomOpened {
                room_id: room_id.clone(),
                title: title.clone(),
                topic: topic.clone(),
                participant_agent_ids: participant_ids.clone(),
            };
            if let Ok(persisted) = backend
                .append_chat_event(&AppendChatEventInput {
                    org_id: worker.org_id.clone(),
                    session_id: parent_session.id.clone(),
                    turn_id: None,
                    event_type: link_event.kind().as_str().to_string(),
                    payload_json: link_event.to_payload_json(),
                    mark_needs_attention: false,
                })
                .await
            {
                let item = format_chat_event(persisted);
                chat_runtime.publish_comms_room_opened(&parent_session, &item);
                parent_chat_linked = true;
            }
        }

        let posted = self
            .post_message_internal(
                owner,
                auth,
                ai_service,
                chat_runtime,
                hosts,
                &worker.org_id,
                &room_id,
                CommsMessageSenderKind::Agent,
                Some(worker.agent_id.clone()),
                None,
                initial_content,
                mentions,
                false,
            )
            .await?;

        let participant_items = created_participants
            .iter()
            .map(|p| format_participant_item(p, &agents, &teams))
            .collect();

        Ok(WorkerOpenCommsRoomResponse {
            room: posted.room,
            participants: participant_items,
            initial_message: posted.message,
            enqueued_turns: posted.enqueued_turns,
            parent_chat_linked,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn post_message_as_worker(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        worker: &WorkerPrincipal,
        room_id: &RoomId,
        req: PostCommsMessageRequest,
    ) -> Result<PostCommsMessageResponse, OwnerError> {
        if !worker.allows_comms_room(room_id) {
            return Err(OwnerError::Forbidden(
                "worker token is scoped to a different communication room",
            ));
        }
        let content = validate_comms_message_content(&req.content).map_err(map_comms_err)?;
        let mentions = validate_comms_mentions(&req.mentioned_agent_ids).map_err(map_comms_err)?;

        let backend = owner.backend();
        let Some(_room) = backend.get_comms_room(&worker.org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let Some(agent) = backend.get_agent(&worker.org_id, &worker.agent_id).await? else {
            return Err(OwnerError::Forbidden("authenticated agent not found"));
        };
        if agent.status() != AgentStatus::Active {
            return Err(OwnerError::Forbidden("authenticated agent is not active"));
        }
        let participants = backend
            .list_comms_participants(&worker.org_id, room_id)
            .await?;
        if !participants.iter().any(|p| p.agent_id == worker.agent_id) {
            return Err(OwnerError::Forbidden(
                "agent is not a participant in this room",
            ));
        }

        self.post_message_internal(
            owner,
            auth,
            ai_service,
            chat_runtime,
            hosts,
            &worker.org_id,
            room_id,
            CommsMessageSenderKind::Agent,
            Some(worker.agent_id.clone()),
            worker.comms_turn_id.clone(),
            content,
            mentions,
            false,
        )
        .await
    }

    pub async fn invite_participant_as_worker(
        &self,
        owner: &OwnerService,
        worker: &WorkerPrincipal,
        room_id: &RoomId,
        req: InviteCommsParticipantRequest,
    ) -> Result<CommsParticipantItem, OwnerError> {
        if !worker.allows_comms_room(room_id) {
            return Err(OwnerError::Forbidden(
                "worker token is scoped to a different communication room",
            ));
        }
        let backend = owner.backend();
        let Some(room) = backend.get_comms_room(&worker.org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        if room.status != CommsRoomStatus::Active {
            return Err(OwnerError::Conflict(
                "cannot invite participants unless the room is active",
            ));
        }

        let (roster, teams, agents) =
            load_org_roster_snapshot(backend.as_ref(), &worker.org_id).await?;
        let existing = backend
            .list_comms_participants(&worker.org_id, room_id)
            .await?;
        let current_set: BTreeSet<AgentId> = existing.iter().map(|p| p.agent_id.clone()).collect();

        roster
            .authorize_invite_to_room(&worker.agent_id, &current_set, &req.agent_id)
            .map_err(map_comms_roster_err)?;

        let invitee = agents
            .iter()
            .find(|a| a.id() == &req.agent_id)
            .ok_or(OwnerError::NotFound("agent not found in organization"))?;
        let upgrade_to_cross_team = existing.iter().any(|p| {
            agents
                .iter()
                .find(|a| a.id() == &p.agent_id)
                .is_some_and(|a| a.team_id() != invitee.team_id())
        });

        let added = backend
            .add_comms_participant(
                &CommsParticipantRecord {
                    room_id: room_id.clone(),
                    agent_id: req.agent_id.clone(),
                    org_id: worker.org_id.clone(),
                    invited_by_agent_id: Some(worker.agent_id.clone()),
                    invited_by_owner: false,
                    joined_at: Utc::now(),
                },
                upgrade_to_cross_team,
            )
            .await?;

        self.mark_active_turn_room_action(&worker.org_id, room_id, worker.comms_turn_id.as_ref());

        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                &worker.org_id,
                room_id,
                worker.comms_turn_id.clone(),
                "participant_invited",
                json!({
                    "room_id": room_id,
                    "agent_id": added.agent_id,
                    "agent_name": invitee.name(),
                    "invited_by_agent_id": worker.agent_id,
                    "invited_by_owner": false,
                }),
            )
            .await;

        Ok(format_participant_item(&added, &agents, &teams))
    }

    pub async fn escalate_room_as_worker(
        &self,
        owner: &OwnerService,
        ai_service: &WorkspaceAiService,
        worker: &WorkerPrincipal,
        room_id: &RoomId,
        req: WorkerEscalateCommsRoomRequest,
    ) -> Result<WorkerEscalateCommsRoomResponse, OwnerError> {
        if !worker.allows_comms_room(room_id) {
            return Err(OwnerError::Forbidden(
                "worker token is scoped to a different communication room",
            ));
        }
        let raw_reason = req.reason.trim();
        if raw_reason.is_empty() || raw_reason.contains('\0') {
            return Err(OwnerError::BadRequest(
                "escalation reason must not be empty",
            ));
        }
        let (safe_reason, _) = ai_service.redact_text(raw_reason);
        let reason_bounded: String = safe_reason
            .trim()
            .chars()
            .take(MAX_ESCALATION_REASON_CHARS)
            .collect();
        if reason_bounded.is_empty() {
            return Err(OwnerError::BadRequest(
                "escalation reason must not be empty",
            ));
        }

        let raw_question = req
            .question
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(q) = raw_question
            && q.contains('\0')
        {
            return Err(OwnerError::BadRequest(
                "escalation question contains invalid characters",
            ));
        }
        let question_text = match raw_question {
            Some(q) => {
                let (safe_q, _) = ai_service.redact_text(q);
                let bounded: String = safe_q
                    .trim()
                    .chars()
                    .take(MAX_ESCALATION_QUESTION_CHARS)
                    .collect();
                if bounded.is_empty() {
                    reason_bounded.clone()
                } else {
                    bounded
                }
            }
            None => reason_bounded.clone(),
        };

        let mut cleaned_options = Vec::new();
        for opt in &req.options {
            let trimmed = opt.trim();
            if trimmed.contains('\0') {
                return Err(OwnerError::BadRequest(
                    "escalation option contains invalid characters",
                ));
            }
            if !trimmed.is_empty() {
                let (safe_opt, _) = ai_service.redact_text(trimmed);
                let bounded: String = safe_opt
                    .trim()
                    .chars()
                    .take(MAX_ESCALATION_OPTION_CHARS)
                    .collect();
                if !bounded.is_empty() {
                    cleaned_options.push(bounded);
                }
            }
        }
        if cleaned_options.len() > 8 {
            return Err(OwnerError::BadRequest(
                "escalation may specify at most 8 options",
            ));
        }

        let backend = owner.backend();
        let Some(agent) = backend.get_agent(&worker.org_id, &worker.agent_id).await? else {
            return Err(OwnerError::Forbidden("authenticated agent not found"));
        };
        if agent.status() != AgentStatus::Active {
            return Err(OwnerError::Forbidden("authenticated agent is not active"));
        }
        let Some(room) = backend.get_comms_room(&worker.org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let participants = backend
            .list_comms_participants(&worker.org_id, room_id)
            .await?;
        if !participants.iter().any(|p| p.agent_id == worker.agent_id) {
            return Err(OwnerError::Forbidden(
                "agent is not a participant in this room",
            ));
        }

        // Fast-path idempotent / status checks before preparing a new card; the backend
        // `escalate_comms_room` enforces the exact same checks atomically under row lock.
        match room.status {
            CommsRoomStatus::Closed => {
                return Err(OwnerError::Conflict("cannot escalate a closed room"));
            }
            CommsRoomStatus::Paused => {
                return Err(OwnerError::Conflict("cannot escalate a paused room"));
            }
            CommsRoomStatus::NeedsOwnerInput => {
                self.mark_active_turn_room_action(
                    &worker.org_id,
                    room_id,
                    worker.comms_turn_id.as_ref(),
                );
                if let Some(ref card_id) = room.escalation_card_id {
                    self.backfill_missing_escalation_question(
                        owner,
                        worker,
                        &room,
                        agent.name(),
                        card_id,
                        &reason_bounded,
                        &question_text,
                        &cleaned_options,
                        req.recommended_option.as_deref(),
                    )
                    .await;
                }
                let summary = self
                    .build_single_room_summary(backend.as_ref(), &worker.org_id, &room)
                    .await?;
                return Ok(WorkerEscalateCommsRoomResponse {
                    room: summary,
                    escalation_card_id: room.escalation_card_id,
                });
            }
            CommsRoomStatus::Active => {}
        }

        // Resolve an active product for Decision Inbox card routing without ever picking an
        // archived product (which would fail with 409) and only attach project_id/ticket_id
        // when they belong to that resolved active product (satisfying composite DB FKs).
        let products = backend.list_products_for_org(&worker.org_id).await?;
        let is_active_product = |pid: &ProductId| {
            products
                .iter()
                .any(|p| p.product.id() == pid && !p.product.status().is_archived())
        };
        let ticket_rec = match room.ticket_id.as_ref() {
            Some(tid) => backend.get_ticket(&worker.org_id, tid).await?,
            None => None,
        };
        let project_rec = match room.project_id.as_ref() {
            Some(proj_id) => backend.get_project(&worker.org_id, proj_id).await?,
            None => None,
        };
        let target_product_id: Option<ProductId> = match room.product_id.as_ref() {
            Some(pid) => is_active_product(pid).then(|| pid.clone()),
            None => ticket_rec
                .as_ref()
                .map(|t| &t.product_id)
                .filter(|pid| is_active_product(pid))
                .cloned()
                .or_else(|| {
                    project_rec
                        .as_ref()
                        .map(|p| &p.product_id)
                        .filter(|pid| is_active_product(pid))
                        .cloned()
                })
                .or_else(|| {
                    products
                        .iter()
                        .find(|p| !p.product.status().is_archived())
                        .map(|p| p.product.id().clone())
                }),
        };

        let (decision_card, inbox_metadata) = if let Some(product_id) = target_product_id {
            let mut card_project_id = project_rec
                .as_ref()
                .filter(|p| p.product_id == product_id)
                .map(|p| p.id.clone());
            let matched_ticket = ticket_rec.as_ref().filter(|t| {
                t.product_id == product_id
                    && card_project_id
                        .as_ref()
                        .is_none_or(|pid| &t.project_id == pid)
            });
            let card_ticket_id = matched_ticket.map(|t| t.id.clone());
            if card_project_id.is_none()
                && let Some(ticket) = matched_ticket
            {
                card_project_id = Some(ticket.project_id.clone());
            }
            let card_id =
                DecisionCardId::new(generate_hex_id("card_")?).map_err(|_| OwnerError::Internal)?;
            let card_title = format!("Room Escalation: {}", room.title)
                .chars()
                .take(160)
                .collect::<String>();
            let card = DecisionCard::new(
                card_id,
                worker.org_id.clone(),
                product_id,
                card_title,
                DecisionCardKind::ClarificationQuestion {
                    question: question_text.clone(),
                    options: cleaned_options.clone(),
                },
            )
            .map_err(|_| OwnerError::BadRequest("invalid escalation decision card"))?
            .with_context(
                card_project_id,
                card_ticket_id,
                Some(worker.agent_id.clone()),
            )
            .map_err(|_| OwnerError::Internal)?;

            let meta = json!({
                "source": "agent_comms_room",
                "comms_room_id": room_id,
                "comms_room_title": room.title,
                "comms_room_url": format!("/comms?room={}", room_id.as_str()),
                "escalated_by_agent_id": worker.agent_id,
                "why_you": reason_bounded,
                "after_your_answer": format!("Reply or resume room {} in /comms?room={}", room.title, room_id.as_str()),
            });
            (Some(card), meta)
        } else {
            (None, json!({}))
        };

        let escalated = backend
            .escalate_comms_room(&EscalateCommsRoomInput {
                org_id: worker.org_id.clone(),
                room_id: room_id.clone(),
                pause_reason: reason_bounded.clone(),
                decision_card,
                inbox_metadata,
            })
            .await?;

        self.mark_active_turn_room_action(&worker.org_id, room_id, worker.comms_turn_id.as_ref());

        if !escalated.already_escalated {
            let interrupt_msg = escalated
                .room
                .pause_reason
                .as_deref()
                .unwrap_or("Escalated to owner");
            let _ = self
                .interrupt_room_turn(
                    &worker.org_id,
                    room_id,
                    interrupt_msg,
                    worker.comms_turn_id.as_ref(),
                )
                .await;
            let _ = self
                .record_and_publish_event(
                    backend.as_ref(),
                    &worker.org_id,
                    room_id,
                    worker.comms_turn_id.clone(),
                    "room_escalated",
                    json!({
                        "room_id": room_id,
                        "status": escalated.room.status,
                        "pause_reason": escalated.room.pause_reason,
                        "escalated_by_agent_id": worker.agent_id,
                        "escalation_card_id": escalated.escalation_card_id,
                    }),
                )
                .await;

            // Create a structured `agent_question` paired with this escalation so it surfaces
            // inline in `/comms` and projects cleanly in `/inbox`.
            self.create_and_emit_escalation_question(
                owner,
                worker,
                &escalated.room,
                agent.name(),
                escalated.escalation_card_id.clone(),
                &reason_bounded,
                &question_text,
                &cleaned_options,
                req.recommended_option.as_deref(),
            )
            .await;
        } else if let Some(ref card_id) = escalated.escalation_card_id {
            self.backfill_missing_escalation_question(
                owner,
                worker,
                &escalated.room,
                agent.name(),
                card_id,
                &reason_bounded,
                &question_text,
                &cleaned_options,
                req.recommended_option.as_deref(),
            )
            .await;
        }

        let summary = self
            .build_single_room_summary(backend.as_ref(), &worker.org_id, &escalated.room)
            .await?;
        Ok(WorkerEscalateCommsRoomResponse {
            room: summary,
            escalation_card_id: escalated.escalation_card_id,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn backfill_missing_escalation_question(
        &self,
        owner: &OwnerService,
        worker: &WorkerPrincipal,
        room: &CommsRoomRecord,
        asked_by_agent_name: &str,
        card_id: &DecisionCardId,
        reason_bounded: &str,
        question_text: &str,
        cleaned_options: &[String],
        recommended_option: Option<&str>,
    ) {
        let backend = owner.backend();
        if !matches!(
            backend
                .find_agent_question_by_escalation_card(&worker.org_id, card_id)
                .await,
            Ok(None)
        ) {
            return;
        }
        let (card_question, card_options) = match backend
            .get_decision_card_record(&worker.org_id, card_id)
            .await
        {
            Ok(Some(rec)) => {
                if !rec.card.is_pending() {
                    return;
                }
                match rec.card.kind() {
                    DecisionCardKind::ClarificationQuestion { question, options } => {
                        (question.clone(), options.clone())
                    }
                    _ => (question_text.to_string(), cleaned_options.to_vec()),
                }
            }
            Ok(None) | Err(_) => return,
        };
        self.create_and_emit_escalation_question(
            owner,
            worker,
            room,
            asked_by_agent_name,
            Some(card_id.clone()),
            room.pause_reason.as_deref().unwrap_or(reason_bounded),
            &card_question,
            &card_options,
            recommended_option,
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_and_emit_escalation_question(
        &self,
        owner: &OwnerService,
        worker: &WorkerPrincipal,
        room: &CommsRoomRecord,
        asked_by_agent_name: &str,
        escalation_card_id: Option<DecisionCardId>,
        reason_bounded: &str,
        question_text: &str,
        cleaned_options: &[String],
        recommended_option: Option<&str>,
    ) {
        let Ok(question_id) = generate_question_id() else {
            return;
        };
        let backend = owner.backend();
        let prompts =
            build_escalation_question_prompt(question_text, cleaned_options, recommended_option);
        match backend
            .create_agent_question(CreateAgentQuestionRecord {
                id: question_id,
                org_id: worker.org_id.clone(),
                source_kind: AgentQuestionSourceKind::Comms,
                chat_session_id: None,
                comms_room_id: Some(room.id.clone()),
                comms_room_title: Some(room.title.clone()),
                turn_id: worker
                    .comms_turn_id
                    .as_ref()
                    .map(|id| id.as_str().to_string()),
                escalation_card_id: escalation_card_id.clone(),
                asked_by_agent_id: worker.agent_id.clone(),
                asked_by_agent_name: asked_by_agent_name.to_string(),
                title: room.title.clone(),
                context: Some(reason_bounded.to_string()),
                questions: prompts,
            })
            .await
        {
            Ok(created_q) => {
                let _ = self
                    .record_and_publish_event(
                        backend.as_ref(),
                        &worker.org_id,
                        &room.id,
                        worker.comms_turn_id.clone(),
                        "question_requested",
                        json!({
                            "question_id": created_q.id,
                            "room_id": room.id,
                            "status": room.status,
                            "escalation_card_id": created_q.escalation_card_id,
                            "question": created_q,
                        }),
                    )
                    .await;
            }
            Err(err) => {
                tracing::warn!(
                    org_id = %worker.org_id,
                    room_id = %room.id,
                    card_id = ?escalation_card_id,
                    error = ?err,
                    "failed to create inline agent_question for comms room escalation"
                );
            }
        }
    }

    fn mark_active_turn_room_action(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: Option<&RoomTurnId>,
    ) {
        let Some(turn_id) = turn_id else {
            return;
        };
        let active = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ctrl) = active.get(&(org_id.clone(), room_id.clone()))
            && &ctrl.turn_id == turn_id
        {
            ctrl.performed_room_action.store(true, Ordering::SeqCst);
        }
    }

    /// Resolves a live mid-turn approval request inside a comms room (either a room-scoped live
    /// approval or a Decision-Inbox-backed approval card), waking the paused agent turn and
    /// emitting `"approval_resolved"` on the room event stream.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_room_approval(
        &self,
        owner: &OwnerService,
        _auth: &AuthService,
        ai_service: &WorkspaceAiService,
        _chat_runtime: &ChatRuntimeEngine,
        _hosts: &HostService,
        principal: &OwnerPrincipal,
        requested_org_id: Option<&str>,
        room_id: &RoomId,
        decision_card_id: &DecisionCardId,
        req: ResolveCommsApprovalRequest,
    ) -> Result<ResolveCommsApprovalResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let Some(room) = owner.backend().get_comms_room(&org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };

        enum RoomApprovalClaim {
            Claimed {
                turn_id: RoomTurnId,
                target_agent_id: AgentId,
                guard: ResolvingRoomApprovalGuard,
            },
            Wait(Arc<Notify>),
            AlreadyTerminal,
            NotFound,
        }

        let key = (org_id.clone(), room_id.clone(), decision_card_id.clone());
        let claim = loop {
            let step = {
                let mut map = self
                    .pending_room_approvals
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                match map.get_mut(&key) {
                    Some(entry) => match &entry.state {
                        RoomApprovalState::Pending { .. } => {
                            let done = Arc::new(Notify::new());
                            let prev = std::mem::replace(
                                &mut entry.state,
                                RoomApprovalState::Resolving {
                                    done: Arc::clone(&done),
                                },
                            );
                            let RoomApprovalState::Pending { tx } = prev else {
                                unreachable!("matched Pending above");
                            };
                            RoomApprovalClaim::Claimed {
                                turn_id: entry.turn_id.clone(),
                                target_agent_id: entry.target_agent_id.clone(),
                                guard: ResolvingRoomApprovalGuard {
                                    map: Arc::clone(&self.pending_room_approvals),
                                    key: key.clone(),
                                    tx: Some(tx),
                                    done,
                                },
                            }
                        }
                        RoomApprovalState::Resolving { done } => {
                            RoomApprovalClaim::Wait(Arc::clone(done))
                        }
                        RoomApprovalState::Resolved | RoomApprovalState::Cancelled => {
                            RoomApprovalClaim::AlreadyTerminal
                        }
                    },
                    None => RoomApprovalClaim::NotFound,
                }
            };
            match step {
                RoomApprovalClaim::Wait(done) => {
                    let notified = done.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    let still_resolving = {
                        let map = self
                            .pending_room_approvals
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        map.get(&key).is_some_and(|e| {
                            matches!(
                                &e.state,
                                RoomApprovalState::Resolving { done: cur }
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
            RoomApprovalClaim::Wait(_) => unreachable!("Wait handled in loop"),
            RoomApprovalClaim::AlreadyTerminal => Err(OwnerError::Conflict(
                "approval request has already been resolved",
            )),
            RoomApprovalClaim::Claimed {
                turn_id,
                target_agent_id,
                guard,
            } => {
                if req.approve && room.status != CommsRoomStatus::Active {
                    drop(guard);
                    let _ = self
                        .interrupt_room_turn_if_active_turn_matches(
                            &org_id,
                            room_id,
                            &turn_id,
                            "Comms room is no longer active before approval resolution",
                        )
                        .await;
                    let _ = self
                        .cancel_single_comms_approval(
                            owner.backend().as_ref(),
                            ai_service,
                            &org_id,
                            room_id,
                            Some(&turn_id),
                            Some(&target_agent_id),
                            decision_card_id,
                            "cancelled",
                            "comms room is not active",
                        )
                        .await;
                    return Err(OwnerError::Conflict("comms room is not active"));
                }
                let safe_note = req.note.as_deref().and_then(|raw| {
                    let (redacted, _) = ai_service.redact_text(raw);
                    let clean = truncate_utf8(redacted.replace('\0', "").trim(), 256);
                    (!clean.is_empty()).then_some(clean)
                });
                let resolution = if req.approve {
                    "approved".to_string()
                } else {
                    "rejected".to_string()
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
                        reason: safe_note.clone(),
                    }
                };
                let commit_backend = Arc::clone(owner.backend());
                let commit_engine = self.clone();
                let commit_ai = ai_service.clone();
                let commit_org_id = org_id.clone();
                let commit_room_id = room_id.clone();
                let commit_card_id = decision_card_id.clone();
                let commit_resolution = resolution.clone();
                let approved = req.approve;
                tokio::spawn(async move {
                    let lease_chrono = ChronoDuration::from_std(commit_engine.lease_duration())
                        .unwrap_or_else(|_| ChronoDuration::seconds(360));
                    match commit_engine
                        .renew_comms_turn_lease_with_retry(
                            commit_backend.as_ref(),
                            &commit_org_id,
                            &commit_room_id,
                            &turn_id,
                            lease_chrono,
                        )
                        .await
                    {
                        Ok(true) => {}
                        Ok(false) => {
                            tracing::warn!(
                                org_id = %commit_org_id,
                                room_id = %commit_room_id,
                                turn_id = %turn_id,
                                card_id = %commit_card_id,
                                "comms turn lease lost during room approval resolution; aborting resolution"
                            );
                            // Drop the `Resolving` guard FIRST so `interrupt_room_turn_if_active_turn_matches`
                            // / `cancel_single_comms_approval` does NOT deadlock waiting on `done`.
                            drop(guard);
                            let _ = commit_engine
                                .interrupt_room_turn_if_active_turn_matches(
                                    &commit_org_id,
                                    &commit_room_id,
                                    &turn_id,
                                    "Turn lease lost before approval resolution",
                                )
                                .await;
                            let _ = commit_engine
                                .cancel_single_comms_approval(
                                    commit_backend.as_ref(),
                                    &commit_ai,
                                    &commit_org_id,
                                    &commit_room_id,
                                    Some(&turn_id),
                                    Some(&target_agent_id),
                                    &commit_card_id,
                                    "cancelled",
                                    "comms turn is no longer active",
                                )
                                .await;
                            return Err(OwnerError::Conflict("comms turn is no longer active"));
                        }
                        Err(err) => {
                            tracing::warn!(
                                org_id = %commit_org_id,
                                room_id = %commit_room_id,
                                turn_id = %turn_id,
                                card_id = %commit_card_id,
                                error = ?err,
                                "failed to confirm comms turn lease after retries during room approval resolution; failing closed"
                            );
                            drop(guard);
                            return Err(OwnerError::ServiceUnavailable(
                                "unable to confirm comms turn lease",
                            ));
                        }
                    }
                    let _ = commit_engine
                        .record_and_publish_event(
                            commit_backend.as_ref(),
                            &commit_org_id,
                            &commit_room_id,
                            Some(turn_id.clone()),
                            "approval_resolved",
                            json!({
                                "turn_id": turn_id,
                                "target_agent_id": target_agent_id,
                                "decision_card_id": commit_card_id,
                                "approved": approved,
                                "resolution": commit_resolution,
                                "reason": safe_note,
                            }),
                        )
                        .await?;
                    let (tx, done) = guard.commit();
                    let _ = tx.send(decision);
                    done.notify_waiters();
                    Ok::<(), OwnerError>(())
                })
                .await
                .map_err(|_| OwnerError::Internal)??;

                Ok(ResolveCommsApprovalResponse {
                    room_id: room_id.clone(),
                    decision_card_id: decision_card_id.clone(),
                    approved: req.approve,
                    resolution,
                })
            }
            RoomApprovalClaim::NotFound => {
                let Some(card_rec) = owner
                    .backend()
                    .get_decision_card_record(&org_id, decision_card_id)
                    .await?
                else {
                    return Err(OwnerError::NotFound("approval request not found"));
                };
                let linked_room = card_rec
                    .inbox_metadata
                    .get("comms_room_id")
                    .and_then(Value::as_str);
                let is_comms_approval = card_rec
                    .inbox_metadata
                    .get("comms_approval")
                    .and_then(Value::as_bool)
                    == Some(true);
                if linked_room != Some(room_id.as_str()) || !is_comms_approval {
                    return Err(OwnerError::NotFound("approval request not found"));
                }
                if !card_rec.card.is_pending() {
                    return Err(OwnerError::Conflict(
                        "approval request has already been resolved",
                    ));
                }

                if req.approve {
                    let linked_turn_id = card_rec
                        .inbox_metadata
                        .get("comms_turn_id")
                        .and_then(Value::as_str)
                        .and_then(|raw| RoomTurnId::new(raw).ok());
                    let linked_agent_id = card_rec
                        .inbox_metadata
                        .get("comms_agent_id")
                        .and_then(Value::as_str)
                        .and_then(|raw| AgentId::new(raw).ok())
                        .or_else(|| card_rec.card.requested_by().cloned());

                    if room.status != CommsRoomStatus::Active {
                        let _ = self
                            .cancel_single_comms_approval(
                                owner.backend().as_ref(),
                                ai_service,
                                &org_id,
                                room_id,
                                linked_turn_id.as_ref(),
                                linked_agent_id.as_ref(),
                                decision_card_id,
                                "cancelled",
                                "comms room is not active",
                            )
                            .await;
                        return Err(OwnerError::Conflict("comms room is not active"));
                    }

                    let turn_still_running = match linked_turn_id.as_ref() {
                        Some(tid) => {
                            let turns = self
                                .list_comms_turns_for_approval_guard(
                                    owner.backend().as_ref(),
                                    &org_id,
                                    room_id,
                                )
                                .await?;
                            turns
                                .iter()
                                .any(|t| &t.id == tid && t.status == CommsTurnStatus::Running)
                        }
                        None => false,
                    };
                    if !turn_still_running {
                        let _ = self
                            .cancel_single_comms_approval(
                                owner.backend().as_ref(),
                                ai_service,
                                &org_id,
                                room_id,
                                linked_turn_id.as_ref(),
                                linked_agent_id.as_ref(),
                                decision_card_id,
                                "cancelled",
                                "comms turn is no longer active",
                            )
                            .await;
                        return Err(OwnerError::Conflict("comms turn is no longer active"));
                    }

                    // If this replica owns the active turn / pending inbox approval waiter,
                    // confirm lease renewal BEFORE resolving the Inbox card to Approved.
                    let local_turn_id = {
                        let map = self
                            .pending_inbox_approvals
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        map.get(&(org_id.clone(), decision_card_id.clone()))
                            .map(|entry| entry.turn_id.clone())
                    }
                    .or_else(|| {
                        let active = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
                        active
                            .get(&(org_id.clone(), room_id.clone()))
                            .map(|ctrl| ctrl.turn_id.clone())
                            .filter(|active_tid| linked_turn_id.as_ref() == Some(active_tid))
                    });

                    if let Some(tid) = local_turn_id {
                        let lease_chrono = ChronoDuration::from_std(self.lease_duration())
                            .unwrap_or_else(|_| ChronoDuration::seconds(360));
                        match self
                            .renew_comms_turn_lease_with_retry(
                                owner.backend().as_ref(),
                                &org_id,
                                room_id,
                                &tid,
                                lease_chrono,
                            )
                            .await
                        {
                            Ok(true) => {}
                            Ok(false) => {
                                let _ = self
                                    .interrupt_room_turn_if_active_turn_matches(
                                        &org_id,
                                        room_id,
                                        &tid,
                                        "Turn lease lost before approval resolution",
                                    )
                                    .await;
                                let _ = self
                                    .cancel_single_comms_approval(
                                        owner.backend().as_ref(),
                                        ai_service,
                                        &org_id,
                                        room_id,
                                        Some(&tid),
                                        linked_agent_id.as_ref(),
                                        decision_card_id,
                                        "cancelled",
                                        "comms turn is no longer active",
                                    )
                                    .await;
                                return Err(OwnerError::Conflict("comms turn is no longer active"));
                            }
                            Err(err) => {
                                tracing::warn!(
                                    org_id = %org_id,
                                    room_id = %room_id,
                                    turn_id = %tid,
                                    card_id = %decision_card_id,
                                    error = ?err,
                                    "failed to confirm comms turn lease after retries before resolving inbox approval card; failing closed"
                                );
                                return Err(OwnerError::ServiceUnavailable(
                                    "unable to confirm comms turn lease",
                                ));
                            }
                        }
                    }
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
                        Some(trimmed.unwrap_or("Rejected from agent room").to_string())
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
                    let outcome = self
                        .handle_comms_approval_card_resolved(owner, &resolved_record)
                        .await;
                    if req.approve {
                        match outcome {
                            CommsApprovalDeliveryOutcome::Delivered
                            | CommsApprovalDeliveryOutcome::PendingOwnerReconcile
                            | CommsApprovalDeliveryOutcome::DeferredTransient => {}
                            CommsApprovalDeliveryOutcome::TurnInactive => {
                                return Err(OwnerError::Conflict("comms turn is no longer active"));
                            }
                            CommsApprovalDeliveryOutcome::LeaseError => {
                                return Err(OwnerError::ServiceUnavailable(
                                    "failed to confirm comms turn lease",
                                ));
                            }
                        }
                    }
                }
                let resolution = if req.approve {
                    "approved".to_string()
                } else {
                    "rejected".to_string()
                };
                Ok(ResolveCommsApprovalResponse {
                    room_id: room_id.clone(),
                    decision_card_id: decision_card_id.clone(),
                    approved: req.approve,
                    resolution,
                })
            }
        }
    }

    /// Hook invoked after an owner resolves a Decision Inbox card so any comms-room approval or
    /// escalation card is handled cleanly: live mid-turn room approval cards wake their paused
    /// turn and emit `"approval_resolved"`, while escalation cards automatically resume the room,
    /// deliver the owner's resolution as an Owner message, and enqueue + wake a follow-up turn.
    ///
    /// Returns:
    /// - `None` when the card is not linked to a comms room or the resolution is
    ///   `Superseded`/`Expired`.
    /// - `Some(true)` when the resolution was delivered (including idempotent retry hits) or
    ///   cleanly skipped because the room is deleted, already closed, or moved on to a newer
    ///   escalation card.
    /// - `Some(false)` when a delivery-blocking conflict (e.g. room manually paused without a
    ///   matching escalation card, or paused at `MAX_COMMS_ROOM_TURN_LIMIT`) or a transient
    ///   backend error after bounded retries prevented delivery.
    #[allow(clippy::too_many_arguments)]
    pub async fn on_decision_card_resolved(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        record: &DecisionCardRecord,
    ) -> Option<bool> {
        // 1. First check whether this card is a live mid-turn room approval request
        //    (`comms_approval: true` / `comms_turn_id` or an active waiter in
        //    `pending_inbox_approvals`). If so, deliver the approval decision directly to the
        //    paused turn and emit `"approval_resolved"` WITHOUT posting an escalation message.
        let org_id = record.card.org_id().clone();
        let is_mid_turn_comms_approval = record
            .inbox_metadata
            .get("comms_approval")
            .and_then(Value::as_bool)
            == Some(true)
            || record.inbox_metadata.get("comms_turn_id").is_some()
            || {
                let map = self
                    .pending_inbox_approvals
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                map.contains_key(&(org_id.clone(), record.card.id().clone()))
            };
        if is_mid_turn_comms_approval {
            return Some(matches!(
                self.handle_comms_approval_card_resolved(owner, record)
                    .await,
                CommsApprovalDeliveryOutcome::Delivered
                    | CommsApprovalDeliveryOutcome::PendingOwnerReconcile
            ));
        }

        if record.inbox_metadata.get("source").and_then(Value::as_str) != Some("agent_comms_room") {
            return None;
        }
        let room_id = record
            .inbox_metadata
            .get("comms_room_id")
            .and_then(Value::as_str)
            .and_then(|raw| RoomId::new(raw).ok())?;

        let raw_owner_message = format_decision_card_resolution_owner_message(record)?;

        let (redacted, _) = ai_service.redact_text(&raw_owner_message);
        let cleaned = redacted.replace('\0', "");
        let bounded = truncate_utf8(cleaned.trim(), MAX_COMMS_MESSAGE_CONTENT_LEN);
        let Ok(safe_content) = validate_comms_message_content(&bounded) else {
            return Some(false);
        };

        // Generate a single deterministic `RoomMessageId` ONCE before the retry loop so a retry
        // after a transient commit-ack drop is idempotent and cannot insert duplicate messages.
        let Ok(msg_id_raw) = generate_hex_id("rmsg_") else {
            return Some(false);
        };
        let Ok(message_id) = RoomMessageId::new(msg_id_raw) else {
            return Some(false);
        };

        const RETRY_BACKOFFS_MS: [Option<u64>; 3] = [Some(50), Some(150), None];
        for (attempt, backoff_ms) in RETRY_BACKOFFS_MS.into_iter().enumerate() {
            match self
                .try_deliver_decision_card_resolution(
                    owner,
                    auth,
                    ai_service,
                    chat_runtime,
                    hosts,
                    record,
                    &org_id,
                    &room_id,
                    &message_id,
                    &safe_content,
                )
                .await
            {
                DeliveryAttemptOutcome::Delivered => return Some(true),
                DeliveryAttemptOutcome::CleanSkip(reason) => {
                    tracing::debug!(
                        org_id = %org_id,
                        room_id = %room_id,
                        card_id = %record.card.id(),
                        reason,
                        "skipping stale or closed comms room delivery on decision card resolution"
                    );
                    return Some(true);
                }
                DeliveryAttemptOutcome::DeliveryBlocked(reason) => {
                    tracing::warn!(
                        org_id = %org_id,
                        room_id = %room_id,
                        card_id = %record.card.id(),
                        reason,
                        "delivery of decision card resolution to comms room blocked by room state"
                    );
                    return Some(false);
                }
                DeliveryAttemptOutcome::RetryableError(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        room_id = %room_id,
                        card_id = %record.card.id(),
                        attempt = attempt + 1,
                        error = ?err,
                        "transient failure delivering decision card resolution to comms room"
                    );
                    let Some(delay_ms) = backoff_ms else {
                        return Some(false);
                    };
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
            }
        }
        Some(false)
    }

    fn deliver_pending_room_approval_decision(
        &self,
        org_id: &OrgId,
        card_id: &DecisionCardId,
        decision: ChatApprovalDecision,
    ) -> Option<(RoomId, RoomTurnId, AgentId, bool)> {
        let mut map = self
            .pending_inbox_approvals
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.remove(&(org_id.clone(), card_id.clone())).map(|entry| {
            let sent = entry.tx.send(decision).is_ok();
            (entry.room_id, entry.turn_id, entry.target_agent_id, sent)
        })
    }

    async fn latest_approval_resolved_event_for_card(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
        card_id: &DecisionCardId,
    ) -> Result<Option<RecordedApprovalResolution>, OwnerError> {
        #[cfg(test)]
        {
            let mut rem = self
                .test_fail_latest_approval_event_remaining
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if *rem > 0 {
                *rem -= 1;
                return Err(OwnerError::ServiceUnavailable(
                    "injected transient get_latest_comms_approval_resolved_event error",
                ));
            }
        }
        let latest = backend
            .get_latest_comms_approval_resolved_event(org_id, room_id, card_id)
            .await?;
        Ok(latest.map(|ev| RecordedApprovalResolution {
            approved: ev
                .payload_json
                .get("approved")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            resolution: ev
                .payload_json
                .get("resolution")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            reason: ev
                .payload_json
                .get("reason")
                .and_then(Value::as_str)
                .map(ToString::to_string),
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_approval_resolved_with_retry(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: Option<RoomTurnId>,
        target_agent_id: Option<AgentId>,
        card_id: &DecisionCardId,
        approved: bool,
        resolution: &str,
        reason: Option<String>,
        emit_on_lookup_err: bool,
        supersede_approved: bool,
    ) -> bool {
        const RETRY_BACKOFFS_MS: [Option<u64>; 3] = [Some(50), Some(150), None];
        let mut should_emit = emit_on_lookup_err;
        for (attempt, backoff_ms) in RETRY_BACKOFFS_MS.into_iter().enumerate() {
            match self
                .latest_approval_resolved_event_for_card(backend, org_id, room_id, card_id)
                .await
            {
                Ok(None) => {
                    should_emit = true;
                    break;
                }
                Ok(Some(latest)) => {
                    should_emit = supersede_approved && latest.approved;
                    break;
                }
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        room_id = %room_id,
                        card_id = %card_id,
                        attempt = attempt + 1,
                        emit_on_lookup_err,
                        error = ?err,
                        "transient error inspecting latest approval_resolved event"
                    );
                    if let Some(delay_ms) = backoff_ms {
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    }
                }
            }
        }
        if !should_emit {
            return false;
        }
        for (attempt, backoff_ms) in RETRY_BACKOFFS_MS.into_iter().enumerate() {
            if attempt > 0 {
                match self
                    .latest_approval_resolved_event_for_card(backend, org_id, room_id, card_id)
                    .await
                {
                    Ok(None) => {}
                    Ok(Some(latest)) => {
                        if !(supersede_approved && latest.approved) {
                            return false;
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            org_id = %org_id,
                            room_id = %room_id,
                            card_id = %card_id,
                            attempt = attempt + 1,
                            emit_on_lookup_err,
                            error = ?err,
                            "transient error re-checking latest approval_resolved event before retry"
                        );
                        if !emit_on_lookup_err {
                            if let Some(delay_ms) = backoff_ms {
                                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                            }
                            continue;
                        }
                    }
                }
            }
            #[cfg(test)]
            let injected_publish_err = {
                let mut rem = self
                    .test_fail_record_approval_resolved_remaining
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
            let injected_publish_err = false;
            let publish_res = if injected_publish_err {
                Err(OwnerError::ServiceUnavailable(
                    "injected transient approval_resolved publish error",
                ))
            } else {
                let res = self
                    .record_and_publish_event(
                        backend,
                        org_id,
                        room_id,
                        turn_id.clone(),
                        "approval_resolved",
                        json!({
                            "turn_id": turn_id,
                            "target_agent_id": target_agent_id,
                            "decision_card_id": card_id,
                            "approved": approved,
                            "resolution": resolution,
                            "reason": reason,
                        }),
                    )
                    .await;
                #[cfg(test)]
                let res = match res {
                    Ok(ev) => {
                        let drop_ack = {
                            let mut rem = self
                                .test_fail_after_commit_approval_resolved_remaining
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            if *rem > 0 {
                                *rem -= 1;
                                true
                            } else {
                                false
                            }
                        };
                        if drop_ack {
                            Err(OwnerError::ServiceUnavailable(
                                "injected post-commit approval_resolved ack drop",
                            ))
                        } else {
                            Ok(ev)
                        }
                    }
                    Err(err) => Err(err),
                };
                res
            };
            match publish_res {
                Ok(_) => return true,
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        room_id = %room_id,
                        card_id = %card_id,
                        attempt = attempt + 1,
                        error = ?err,
                        "transient error recording and publishing approval_resolved event"
                    );
                    if let Some(delay_ms) = backoff_ms {
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    }
                }
            }
        }
        false
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_cancelled_approval_resolved_if_missing(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: Option<RoomTurnId>,
        target_agent_id: Option<AgentId>,
        card_id: &DecisionCardId,
        reason: &str,
        local_waiter_claimed: bool,
    ) {
        self.record_approval_resolved_with_retry(
            backend,
            org_id,
            room_id,
            turn_id,
            target_agent_id,
            card_id,
            false,
            "cancelled",
            Some(reason.to_string()),
            local_waiter_claimed,
            local_waiter_claimed,
        )
        .await;
    }

    async fn handle_comms_approval_card_resolved(
        &self,
        owner: &OwnerService,
        record: &DecisionCardRecord,
    ) -> CommsApprovalDeliveryOutcome {
        let org_id = record.card.org_id().clone();
        let Some((decision, approved, resolution_label, safe_rejection_reason)) =
            extract_comms_approval_decision_from_card(record)
        else {
            return CommsApprovalDeliveryOutcome::Delivered;
        };

        let claimed_meta = {
            let map = self
                .pending_inbox_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.get(&(org_id.clone(), record.card.id().clone()))
                .map(|entry| {
                    (
                        entry.room_id.clone(),
                        entry.turn_id.clone(),
                        entry.target_agent_id.clone(),
                    )
                })
        };
        if let Some((ref room_id, ref turn_id, ref target_agent_id)) = claimed_meta {
            let lease_chrono = ChronoDuration::from_std(self.lease_duration())
                .unwrap_or_else(|_| ChronoDuration::seconds(360));
            match self
                .renew_comms_turn_lease_with_retry(
                    owner.backend().as_ref(),
                    &org_id,
                    room_id,
                    turn_id,
                    lease_chrono,
                )
                .await
            {
                Ok(true) => {}
                Ok(false) => {
                    let removed = {
                        let mut map = self
                            .pending_inbox_approvals
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        map.remove(&(org_id.clone(), record.card.id().clone()))
                    };
                    tracing::warn!(
                        org_id = %org_id,
                        room_id = %room_id,
                        turn_id = %turn_id,
                        card_id = %record.card.id(),
                        "comms turn lease lost while handling approval card resolution; interrupting turn"
                    );
                    let _ = self
                        .interrupt_room_turn_if_active_turn_matches(
                            &org_id,
                            room_id,
                            turn_id,
                            "Turn lease lost before approval delivery",
                        )
                        .await;
                    if let Some(entry) = removed {
                        let _ = entry.tx.send(ChatApprovalDecision::Rejected {
                            decision_card_id: Some(record.card.id().clone()),
                            resolution: "cancelled".to_string(),
                            reason: Some("comms turn is no longer active".to_string()),
                        });
                        self.record_cancelled_approval_resolved_if_missing(
                            owner.backend().as_ref(),
                            &org_id,
                            room_id,
                            Some(turn_id.clone()),
                            Some(target_agent_id.clone()),
                            record.card.id(),
                            "comms turn is no longer active",
                            true,
                        )
                        .await;
                        return if approved {
                            CommsApprovalDeliveryOutcome::TurnInactive
                        } else {
                            CommsApprovalDeliveryOutcome::Delivered
                        };
                    }
                    match self
                        .latest_approval_resolved_event_for_card(
                            owner.backend().as_ref(),
                            &org_id,
                            room_id,
                            record.card.id(),
                        )
                        .await
                    {
                        Ok(Some(latest)) => {
                            return approval_outcome_from_recorded_event(approved, &latest);
                        }
                        Ok(None) => {
                            return if approved {
                                CommsApprovalDeliveryOutcome::TurnInactive
                            } else {
                                CommsApprovalDeliveryOutcome::Delivered
                            };
                        }
                        Err(err) => {
                            tracing::warn!(
                                org_id = %org_id,
                                room_id = %room_id,
                                turn_id = %turn_id,
                                card_id = %record.card.id(),
                                error = ?err,
                                "failed to inspect latest approval_resolved event after losing local waiter race on lease loss; deferring"
                            );
                            return CommsApprovalDeliveryOutcome::DeferredTransient;
                        }
                    }
                }
                Err(err) => {
                    let removed = {
                        let mut map = self
                            .pending_inbox_approvals
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        map.remove(&(org_id.clone(), record.card.id().clone()))
                    };
                    if let Some(entry) = removed {
                        tracing::warn!(
                            org_id = %org_id,
                            room_id = %room_id,
                            turn_id = %turn_id,
                            card_id = %record.card.id(),
                            error = ?err,
                            "failed to confirm comms turn lease after retries while handling approval card resolution; failing closed"
                        );
                        let _ = self
                            .interrupt_room_turn_if_active_turn_matches(
                                &org_id,
                                room_id,
                                turn_id,
                                "Unable to confirm turn lease before approval delivery",
                            )
                            .await;
                        let _ = entry.tx.send(ChatApprovalDecision::Rejected {
                            decision_card_id: Some(record.card.id().clone()),
                            resolution: "cancelled".to_string(),
                            reason: Some("unable to confirm comms turn lease".to_string()),
                        });
                        self.record_cancelled_approval_resolved_if_missing(
                            owner.backend().as_ref(),
                            &org_id,
                            room_id,
                            Some(turn_id.clone()),
                            Some(target_agent_id.clone()),
                            record.card.id(),
                            "unable to confirm comms turn lease",
                            true,
                        )
                        .await;
                        return if approved {
                            CommsApprovalDeliveryOutcome::LeaseError
                        } else {
                            CommsApprovalDeliveryOutcome::Delivered
                        };
                    }
                    match self
                        .latest_approval_resolved_event_for_card(
                            owner.backend().as_ref(),
                            &org_id,
                            room_id,
                            record.card.id(),
                        )
                        .await
                    {
                        Ok(Some(latest)) => {
                            return approval_outcome_from_recorded_event(approved, &latest);
                        }
                        Ok(None) => {
                            return if approved {
                                CommsApprovalDeliveryOutcome::LeaseError
                            } else {
                                CommsApprovalDeliveryOutcome::Delivered
                            };
                        }
                        Err(err) => {
                            tracing::warn!(
                                org_id = %org_id,
                                room_id = %room_id,
                                turn_id = %turn_id,
                                card_id = %record.card.id(),
                                error = ?err,
                                "failed to inspect latest approval_resolved event after losing local waiter race on lease error; deferring"
                            );
                            return CommsApprovalDeliveryOutcome::DeferredTransient;
                        }
                    }
                }
            }
        }

        let claimed =
            self.deliver_pending_room_approval_decision(&org_id, record.card.id(), decision);

        if let Some((room_id, turn_id, target_agent_id, sent)) = claimed {
            if !sent {
                return CommsApprovalDeliveryOutcome::Delivered;
            }
            self.record_approval_resolved_with_retry(
                owner.backend().as_ref(),
                &org_id,
                &room_id,
                Some(turn_id),
                Some(target_agent_id),
                record.card.id(),
                approved,
                &resolution_label,
                safe_rejection_reason,
                true,
                false,
            )
            .await;
            return CommsApprovalDeliveryOutcome::Delivered;
        }

        // Cross-replica case: the paused turn and its local waiter live on another replica.
        // Never publish an optimistic `approval_resolved` event from a non-owning replica while
        // the linked turn is still `Running`; the owning replica's reconciler confirms the turn
        // lease and acts as the single authoritative writer for the room stream.
        let Some(room_id) = record
            .inbox_metadata
            .get("comms_room_id")
            .and_then(Value::as_str)
            .and_then(|raw| RoomId::new(raw).ok())
        else {
            return CommsApprovalDeliveryOutcome::Delivered;
        };
        let room = match owner.backend().get_comms_room(&org_id, &room_id).await {
            Ok(Some(room)) => room,
            Ok(None) => return CommsApprovalDeliveryOutcome::Delivered,
            Err(err) => {
                tracing::warn!(
                    org_id = %org_id,
                    room_id = %room_id,
                    card_id = %record.card.id(),
                    error = ?err,
                    "transient error loading comms room while handling approval card resolution; deferring event publication"
                );
                return CommsApprovalDeliveryOutcome::DeferredTransient;
            }
        };
        match self
            .latest_approval_resolved_event_for_card(
                owner.backend().as_ref(),
                &org_id,
                &room_id,
                record.card.id(),
            )
            .await
        {
            Ok(Some(latest)) => {
                return approval_outcome_from_recorded_event(approved, &latest);
            }
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(
                    org_id = %org_id,
                    room_id = %room_id,
                    card_id = %record.card.id(),
                    error = ?err,
                    "transient error loading latest approval_resolved event while handling cross-replica approval resolution; deferring"
                );
                return CommsApprovalDeliveryOutcome::DeferredTransient;
            }
        }
        let turn_id = record
            .inbox_metadata
            .get("comms_turn_id")
            .and_then(Value::as_str)
            .and_then(|raw| RoomTurnId::new(raw).ok());
        let target_agent_id = record
            .inbox_metadata
            .get("comms_agent_id")
            .and_then(Value::as_str)
            .and_then(|raw| AgentId::new(raw).ok())
            .or_else(|| record.card.requested_by().cloned());

        if room.status != CommsRoomStatus::Active {
            self.record_cancelled_approval_resolved_if_missing(
                owner.backend().as_ref(),
                &org_id,
                &room_id,
                turn_id,
                target_agent_id,
                record.card.id(),
                "comms room is not active",
                false,
            )
            .await;
            return if approved {
                CommsApprovalDeliveryOutcome::TurnInactive
            } else {
                CommsApprovalDeliveryOutcome::Delivered
            };
        }

        let linked_turn_status = match turn_id.as_ref() {
            Some(tid) => match self
                .list_comms_turns_for_approval_guard(owner.backend().as_ref(), &org_id, &room_id)
                .await
            {
                Ok(turns) => turns.iter().find(|t| &t.id == tid).map(|t| t.status),
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        room_id = %room_id,
                        turn_id = %tid,
                        card_id = %record.card.id(),
                        error = ?err,
                        "transient error loading comms turns while guarding cross-replica approval resolution; deferring event publication to owning replica"
                    );
                    return CommsApprovalDeliveryOutcome::DeferredTransient;
                }
            },
            None => None,
        };

        match linked_turn_status {
            Some(CommsTurnStatus::Running) => CommsApprovalDeliveryOutcome::PendingOwnerReconcile,
            Some(CommsTurnStatus::Completed) => CommsApprovalDeliveryOutcome::Delivered,
            _ => {
                self.record_cancelled_approval_resolved_if_missing(
                    owner.backend().as_ref(),
                    &org_id,
                    &room_id,
                    turn_id,
                    target_agent_id,
                    record.card.id(),
                    "comms turn is no longer active",
                    false,
                )
                .await;
                if approved {
                    CommsApprovalDeliveryOutcome::TurnInactive
                } else {
                    CommsApprovalDeliveryOutcome::Delivered
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn try_deliver_decision_card_resolution(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        record: &DecisionCardRecord,
        org_id: &OrgId,
        room_id: &RoomId,
        message_id: &RoomMessageId,
        safe_content: &str,
    ) -> DeliveryAttemptOutcome {
        let backend = owner.backend();
        match backend.get_comms_room(org_id, room_id).await {
            Ok(Some(_)) => {}
            Ok(None) => return DeliveryAttemptOutcome::CleanSkip("comms room not found"),
            Err(err) => return classify_delivery_error(err),
        }

        let participants = match backend.list_comms_participants(org_id, room_id).await {
            Ok(p) => p,
            Err(err) => return classify_delivery_error(err),
        };
        let agents = match backend.list_agents_for_org(org_id).await {
            Ok(a) => a,
            Err(err) => return classify_delivery_error(err),
        };

        let is_active_participant = |aid: &AgentId| {
            participants.iter().any(|p| &p.agent_id == aid)
                && agents
                    .iter()
                    .any(|a| a.id() == aid && a.status() == AgentStatus::Active)
        };

        let target_agent_id = record
            .inbox_metadata
            .get("escalated_by_agent_id")
            .and_then(Value::as_str)
            .and_then(|raw| AgentId::new(raw).ok())
            .filter(|aid| is_active_participant(aid))
            .or_else(|| {
                record
                    .card
                    .requested_by()
                    .filter(|aid| is_active_participant(aid))
                    .cloned()
            })
            .or_else(|| {
                participants
                    .iter()
                    .map(|p| &p.agent_id)
                    .find(|aid| is_active_participant(aid))
                    .cloned()
            });

        let target_vec: Vec<AgentId> = target_agent_id.into_iter().collect();
        let turn_inputs = match build_comms_turn_inputs(org_id, room_id, message_id, &target_vec) {
            Ok(t) => t,
            Err(err) => return classify_delivery_error(err),
        };

        // Atomically verify escalation_card_id, resume `NeedsOwnerInput` or matching-card `Paused`
        // (extending `turn_limit` if needed under the same lock/tx), deduplicate retries by
        // `message_id`, append the owner message, persist `room_resumed` + `message_posted`
        // lifecycle events in the exact same DB transaction/lock, and enqueue follow-up turns.
        let append_res = match backend
            .append_comms_message_and_enqueue_turns(
                &AppendCommsMessageInput {
                    id: message_id.clone(),
                    org_id: org_id.clone(),
                    room_id: room_id.clone(),
                    sender_kind: CommsMessageSenderKind::Owner,
                    sender_agent_id: None,
                    turn_id: None,
                    content: safe_content.to_string(),
                    mentioned_agent_ids: target_vec.clone(),
                    model: None,
                    tool_summary_json: None,
                    resume_from_owner_input: true,
                    expected_escalation_card_id: Some(record.card.id().clone()),
                    require_no_escalation_card: false,
                    allow_non_active_for_close: false,
                    delivery_events: vec![
                        CommsRoomEventSeed::RoomResumed {
                            resumed_by: "decision_card_resolved".to_string(),
                            decision_card_id: record.card.id().clone(),
                        },
                        CommsRoomEventSeed::MessagePosted {
                            sender_name: Some("Owner".to_string()),
                        },
                    ],
                },
                &turn_inputs,
            )
            .await
        {
            Ok(res) => res,
            Err(err) => return classify_delivery_error(err),
        };

        if append_res.already_existed {
            if append_res.room.status == CommsRoomStatus::Active {
                self.ensure_room_worker(
                    owner.clone(),
                    auth.clone(),
                    ai_service.clone(),
                    chat_runtime.clone(),
                    hosts.clone(),
                    org_id.clone(),
                    room_id.clone(),
                );
            }
            return DeliveryAttemptOutcome::Delivered;
        }

        self.publish_persisted_events(&append_res.persisted_events);

        let resumed = append_res.resumed_from_owner_input;
        if (!append_res.enqueued_turns.is_empty() || !target_vec.is_empty() || resumed)
            && append_res.room.status == CommsRoomStatus::Active
        {
            self.ensure_room_worker(
                owner.clone(),
                auth.clone(),
                ai_service.clone(),
                chat_runtime.clone(),
                hosts.clone(),
                org_id.clone(),
                room_id.clone(),
            );
        }
        DeliveryAttemptOutcome::Delivered
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn close_room_as_worker(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        _hosts: &HostService,
        worker: &WorkerPrincipal,
        room_id: &RoomId,
        req: WorkerCloseCommsRoomRequest,
    ) -> Result<CommsRoomActionResponse, OwnerError> {
        if !worker.allows_comms_room(room_id) {
            return Err(OwnerError::Forbidden(
                "worker token is scoped to a different communication room",
            ));
        }
        let backend = owner.backend();
        let Some(agent) = backend.get_agent(&worker.org_id, &worker.agent_id).await? else {
            return Err(OwnerError::Forbidden("authenticated agent not found"));
        };
        if agent.status() != AgentStatus::Active {
            return Err(OwnerError::Forbidden("authenticated agent is not active"));
        }
        let Some(room) = backend.get_comms_room(&worker.org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let participants = backend
            .list_comms_participants(&worker.org_id, room_id)
            .await?;
        if !participants.iter().any(|p| p.agent_id == worker.agent_id) {
            return Err(OwnerError::Forbidden(
                "agent is not a participant in this room",
            ));
        }

        let mut closing_summary: Option<String> = None;

        if let Some(summary) = req
            .summary
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let safe_summary = redact_and_validate_message_content(ai_service, summary)?;
            closing_summary = Some(safe_summary.clone());
            let msg_id =
                RoomMessageId::new(generate_hex_id("rmsg_")?).map_err(|_| OwnerError::Internal)?;
            let (_, persisted_msg) = backend
                .append_comms_message(&AppendCommsMessageInput {
                    id: msg_id,
                    org_id: worker.org_id.clone(),
                    room_id: room_id.clone(),
                    sender_kind: CommsMessageSenderKind::Agent,
                    sender_agent_id: Some(worker.agent_id.clone()),
                    turn_id: worker.comms_turn_id.clone(),
                    content: safe_summary,
                    mentioned_agent_ids: Vec::new(),
                    model: None,
                    tool_summary_json: None,
                    resume_from_owner_input: false,
                    expected_escalation_card_id: None,
                    require_no_escalation_card: false,
                    allow_non_active_for_close: true,
                    delivery_events: Vec::new(),
                })
                .await?;
            let agents = backend.list_agents_for_org(&worker.org_id).await?;
            let msg_item = format_message_item(&persisted_msg, &agents);
            let _ = self
                .record_and_publish_event(
                    backend.as_ref(),
                    &worker.org_id,
                    room_id,
                    worker.comms_turn_id.clone(),
                    "message_posted",
                    json!({ "message": msg_item }),
                )
                .await;
        }

        let (res, close_res) = self
            .close_room_internal(
                owner,
                chat_runtime,
                &worker.org_id,
                room_id,
                &format!("Closed by {}", worker.agent_id),
                worker.comms_turn_id.as_ref(),
                closing_summary.as_deref(),
                Some(agent.name()),
            )
            .await?;
        self.mark_active_turn_room_action(&worker.org_id, room_id, worker.comms_turn_id.as_ref());

        // Originating `/chat` return bridge: when a worker transitions a chat-originated room to
        // closed (gated atomically on `transitioned_to_closed`), enqueue a concise follow-up
        // report-back turn so the originating agent briefs the owner directly in `/chat`.
        if close_res.transitioned_to_closed
            && let Some(ref origin_sid) = close_res.room.parent_chat_session_id
        {
            let bridge_prompt = build_comms_room_closed_chat_bridge_prompt(
                backend.as_ref(),
                &worker.org_id,
                room_id,
                &room.title,
                closing_summary.as_deref(),
                agent.name(),
            )
            .await;

            if let Err(err) = chat_runtime
                .enqueue_bridge_followup_turn(
                    owner,
                    auth,
                    ai_service,
                    &worker.org_id,
                    origin_sid,
                    bridge_prompt,
                )
                .await
            {
                tracing::warn!(
                    org_id = %worker.org_id,
                    room_id = %room_id,
                    origin_session_id = %origin_sid,
                    error = ?err,
                    "failed to enqueue originating chat follow-up turn after closing comms room"
                );
            }
        }

        Ok(res)
    }

    pub(crate) fn mark_active_turn_room_action_pub(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: Option<&RoomTurnId>,
    ) {
        self.mark_active_turn_room_action(org_id, room_id, turn_id);
    }

    pub(crate) async fn interrupt_room_turn_pub(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        reason: &str,
        exclude_turn_id: Option<&RoomTurnId>,
    ) -> bool {
        self.interrupt_room_turn(org_id, room_id, reason, exclude_turn_id)
            .await
    }

    pub(crate) async fn record_and_publish_event_pub(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: Option<RoomTurnId>,
        event_type: &str,
        payload_json: Value,
    ) -> Result<CommsEventRecord, OwnerError> {
        self.record_and_publish_event(backend, org_id, room_id, turn_id, event_type, payload_json)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn post_message_internal_pub(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        org_id: &OrgId,
        room_id: &RoomId,
        sender_kind: CommsMessageSenderKind,
        sender_agent_id: Option<AgentId>,
        turn_id: Option<RoomTurnId>,
        content: String,
        mentions: Vec<AgentId>,
        resume_from_owner_input: bool,
        expected_escalation_card_id: Option<DecisionCardId>,
        require_no_escalation_card: bool,
        allow_non_active_without_resume: bool,
    ) -> Result<PostCommsMessageResponse, OwnerError> {
        self.post_message_internal_with_options(
            owner,
            auth,
            ai_service,
            chat_runtime,
            hosts,
            org_id,
            room_id,
            sender_kind,
            sender_agent_id,
            turn_id,
            content,
            mentions,
            resume_from_owner_input,
            expected_escalation_card_id,
            require_no_escalation_card,
            allow_non_active_without_resume,
        )
        .await
    }

    // -----------------------------------------------------------------------
    // Internal Message / Turn Enqueueing & Background Turn Runner
    // -----------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    async fn post_message_internal(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        org_id: &OrgId,
        room_id: &RoomId,
        sender_kind: CommsMessageSenderKind,
        sender_agent_id: Option<AgentId>,
        turn_id: Option<RoomTurnId>,
        content: String,
        mentions: Vec<AgentId>,
        resume_from_owner_input: bool,
    ) -> Result<PostCommsMessageResponse, OwnerError> {
        self.post_message_internal_with_options(
            owner,
            auth,
            ai_service,
            chat_runtime,
            hosts,
            org_id,
            room_id,
            sender_kind,
            sender_agent_id,
            turn_id,
            content,
            mentions,
            resume_from_owner_input,
            None,
            false,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn post_message_internal_with_options(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        org_id: &OrgId,
        room_id: &RoomId,
        sender_kind: CommsMessageSenderKind,
        sender_agent_id: Option<AgentId>,
        turn_id: Option<RoomTurnId>,
        content: String,
        mentions: Vec<AgentId>,
        resume_from_owner_input: bool,
        expected_escalation_card_id: Option<DecisionCardId>,
        require_no_escalation_card: bool,
        allow_non_active_without_resume: bool,
    ) -> Result<PostCommsMessageResponse, OwnerError> {
        let backend = owner.backend();
        if backend.get_comms_room(org_id, room_id).await?.is_none() {
            return Err(OwnerError::NotFound("comms room not found"));
        }

        let participants = backend.list_comms_participants(org_id, room_id).await?;
        let agents = backend.list_agents_for_org(org_id).await?;
        let agent_by_id: HashMap<&AgentId, &Agent> = agents.iter().map(|a| (a.id(), a)).collect();

        // Validate every mentioned agent is an active participant, and drop self-mentions so an
        // agent never triggers a turn on itself.
        let mut target_mentions = Vec::with_capacity(mentions.len());
        for mentioned_id in &mentions {
            if sender_agent_id.as_ref() == Some(mentioned_id) {
                continue;
            }
            if !participants.iter().any(|p| &p.agent_id == mentioned_id) {
                return Err(OwnerError::BadRequest(
                    "every mentioned agent must be an active participant in the room",
                ));
            }
            let target_agent = agent_by_id
                .get(mentioned_id)
                .ok_or(OwnerError::NotFound("mentioned agent not found"))?;
            if target_agent.status() != AgentStatus::Active {
                return Err(OwnerError::Conflict(
                    "mentioned participant is paused or disabled",
                ));
            }
            target_mentions.push(mentioned_id.clone());
        }

        let safe_content = redact_and_validate_message_content(ai_service, &content)?;
        let msg_id =
            RoomMessageId::new(generate_hex_id("rmsg_")?).map_err(|_| OwnerError::Internal)?;
        let turn_inputs = build_comms_turn_inputs(org_id, room_id, &msg_id, &target_mentions)?;

        let append_res = backend
            .append_comms_message_and_enqueue_turns(
                &AppendCommsMessageInput {
                    id: msg_id,
                    org_id: org_id.clone(),
                    room_id: room_id.clone(),
                    sender_kind,
                    sender_agent_id: sender_agent_id.clone(),
                    turn_id: turn_id.clone(),
                    content: safe_content,
                    mentioned_agent_ids: target_mentions.clone(),
                    model: None,
                    tool_summary_json: None,
                    resume_from_owner_input,
                    expected_escalation_card_id: if resume_from_owner_input {
                        expected_escalation_card_id
                    } else {
                        None
                    },
                    require_no_escalation_card: resume_from_owner_input
                        && require_no_escalation_card,
                    allow_non_active_for_close: !resume_from_owner_input
                        && allow_non_active_without_resume,
                    delivery_events: Vec::new(),
                },
                &turn_inputs,
            )
            .await?;
        let room = append_res.room;
        let message = append_res.message;
        let enqueued_records = append_res.enqueued_turns;
        let resumed_from_owner_input = append_res.resumed_from_owner_input;
        if resumed_from_owner_input {
            let _ = self
                .record_and_publish_event(
                    backend.as_ref(),
                    org_id,
                    room_id,
                    None,
                    "room_resumed",
                    json!({
                        "room_id": room_id,
                        "status": room.status,
                        "resumed_by": "owner_message",
                    }),
                )
                .await;
        }

        let msg_item = format_message_item(&message, &agents);
        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                org_id,
                room_id,
                turn_id,
                "message_posted",
                json!({
                    "message": msg_item,
                }),
            )
            .await;

        // Always wake the room worker when mentions were enqueued OR when an owner reply resumed
        // `needs_owner_input` (so any previously queued turns drain). Turn-limit auto-pausing is
        // handled atomically inside `claim_next_queued_comms_turn` once any active turn finishes.
        if (!target_mentions.is_empty() || resumed_from_owner_input)
            && room.status == CommsRoomStatus::Active
        {
            self.ensure_room_worker(
                owner.clone(),
                auth.clone(),
                ai_service.clone(),
                chat_runtime.clone(),
                hosts.clone(),
                org_id.clone(),
                room_id.clone(),
            );
        }

        let summary = self
            .build_single_room_summary(backend.as_ref(), org_id, &room)
            .await?;
        let enqueued_turns = enqueued_records
            .iter()
            .map(|t| format_turn_item(t, &agents))
            .collect();

        Ok(PostCommsMessageResponse {
            room: summary,
            message: msg_item,
            enqueued_turns,
            auto_paused: false,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn close_room_internal(
        &self,
        owner: &OwnerService,
        chat_runtime: &ChatRuntimeEngine,
        org_id: &OrgId,
        room_id: &RoomId,
        reason: &str,
        exclude_turn_id: Option<&RoomTurnId>,
        closing_summary: Option<&str>,
        closed_by_agent_name: Option<&str>,
    ) -> Result<(CommsRoomActionResponse, CloseCommsRoomResult), OwnerError> {
        let backend = owner.backend();
        let Some(close_res) = backend.close_comms_room(org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let interrupted = self
            .interrupt_room_turn(org_id, room_id, reason, exclude_turn_id)
            .await;

        for dismissed_q in &close_res.dismissed_questions {
            let _ = self
                .record_and_publish_event(
                    backend.as_ref(),
                    org_id,
                    room_id,
                    exclude_turn_id.cloned(),
                    "question_answered",
                    json!({
                        "question_id": dismissed_q.id,
                        "status": dismissed_q.status,
                        "question": dismissed_q,
                    }),
                )
                .await;
        }

        if close_res.transitioned_to_closed {
            let _ = self
                .record_and_publish_event(
                    backend.as_ref(),
                    org_id,
                    room_id,
                    exclude_turn_id.cloned(),
                    "room_closed",
                    json!({
                        "room_id": room_id,
                        "status": close_res.room.status,
                        "reason": reason,
                        "cancelled_queued_turns": close_res.cancelled_queued_turns,
                    }),
                )
                .await;

            if let Some(ref origin_sid) = close_res.room.parent_chat_session_id {
                let closed_event = ChatTurnEvent::CommsRoomClosed {
                    room_id: room_id.as_str().to_string(),
                    title: close_res.room.title.clone(),
                    summary: closing_summary.map(str::to_string),
                    closed_by_agent_name: closed_by_agent_name.map(str::to_string),
                };
                match backend
                    .append_chat_event(&AppendChatEventInput {
                        org_id: org_id.clone(),
                        session_id: origin_sid.clone(),
                        turn_id: None,
                        event_type: closed_event.kind().as_str().to_string(),
                        payload_json: closed_event.to_payload_json(),
                        mark_needs_attention: closed_by_agent_name.is_some(),
                    })
                    .await
                {
                    Ok(persisted) => {
                        let item = format_chat_event(persisted);
                        if let Ok(Some(origin_session)) =
                            backend.get_chat_session(org_id, origin_sid).await
                        {
                            chat_runtime.publish_session_and_org_event(
                                &origin_session,
                                &item,
                                "comms_room_closed",
                            );
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            org_id = %org_id,
                            room_id = %room_id,
                            origin_session_id = %origin_sid,
                            error = ?err,
                            "failed to append comms_room_closed event to originating chat session"
                        );
                    }
                }
            }
        }

        let summary = self
            .build_single_room_summary(backend.as_ref(), org_id, &close_res.room)
            .await?;
        let cancelled_queued_turns = close_res.cancelled_queued_turns;
        Ok((
            CommsRoomActionResponse {
                room: summary,
                interrupted_active_turn: interrupted,
                cancelled_queued_turns,
            },
            close_res,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn ensure_room_worker(
        &self,
        owner: OwnerService,
        auth: AuthService,
        ai_service: WorkspaceAiService,
        chat_runtime: ChatRuntimeEngine,
        hosts: HostService,
        org_id: OrgId,
        room_id: RoomId,
    ) {
        self.ensure_room_worker_with_claim_retry(
            owner,
            auth,
            ai_service,
            chat_runtime,
            hosts,
            org_id,
            room_id,
            0,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn ensure_room_worker_with_claim_retry(
        &self,
        owner: OwnerService,
        auth: AuthService,
        ai_service: WorkspaceAiService,
        chat_runtime: ChatRuntimeEngine,
        hosts: HostService,
        org_id: OrgId,
        room_id: RoomId,
        claim_retry_attempt: u8,
    ) {
        if self.shutting_down.load(Ordering::SeqCst) {
            return;
        }
        let key = (org_id.clone(), room_id.clone());
        {
            let mut slots = self.room_slots.lock().unwrap_or_else(|e| e.into_inner());
            if !slots.insert(key.clone()) {
                return;
            }
        }
        let engine = self.clone();
        tokio::spawn(async move {
            let slot_guard = RoomSlotGuard {
                slots: Arc::clone(&engine.room_slots),
                key,
                released: false,
            };
            engine
                .drain_room_turns(
                    owner,
                    auth,
                    ai_service,
                    chat_runtime,
                    hosts,
                    org_id,
                    room_id,
                    slot_guard,
                    claim_retry_attempt,
                )
                .await;
        });
    }

    /// Schedules at most one bounded delayed wake per `(org_id, room_id)` so that if a peer
    /// replica holding a fresh `Running` turn crashes before completion, this replica wakes once
    /// the turn's lease expires, recovers the orphaned turn, and drains any `Queued` turns.
    ///
    /// Returns `true` if a new delayed wake was scheduled (including superseding a strictly later
    /// pending wake), or `false` if an equal-or-earlier wake is already pending for the room (or
    /// the engine is shutting down).
    #[allow(clippy::too_many_arguments)]
    pub fn schedule_lease_expiry_wake(
        &self,
        owner: OwnerService,
        auth: AuthService,
        ai_service: WorkspaceAiService,
        chat_runtime: ChatRuntimeEngine,
        hosts: HostService,
        org_id: OrgId,
        room_id: RoomId,
        delay: Duration,
    ) -> bool {
        self.schedule_lease_expiry_wake_attempt(
            owner,
            auth,
            ai_service,
            chat_runtime,
            hosts,
            org_id,
            room_id,
            delay,
            0,
            0,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn schedule_lease_expiry_wake_attempt(
        &self,
        owner: OwnerService,
        auth: AuthService,
        ai_service: WorkspaceAiService,
        chat_runtime: ChatRuntimeEngine,
        hosts: HostService,
        org_id: OrgId,
        room_id: RoomId,
        delay: Duration,
        retry_attempt: u8,
        claim_retry_attempt: u8,
    ) -> bool {
        if self.shutting_down.load(Ordering::SeqCst) {
            return false;
        }
        let bounded_delay = if retry_attempt == 0 && claim_retry_attempt == 0 {
            let max_delay = self
                .lease_duration()
                .saturating_add(LEASE_WAKE_SAFETY_BUFFER);
            delay.clamp(MIN_LEASE_WAKE_DELAY, max_delay.max(MIN_LEASE_WAKE_DELAY))
        } else {
            delay.clamp(Duration::from_millis(10), MAX_LEASE_WAKE_RETRY_DELAY)
        };
        let new_deadline = tokio::time::Instant::now() + bounded_delay;
        let key = (org_id.clone(), room_id.clone());
        let (generation, cancel, scheduled_claim_retry) = {
            let mut wakes = self
                .pending_lease_wakes
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = wakes.get_mut(&key) {
                if new_deadline < existing.deadline {
                    existing.cancel.notify_one();
                    let generation = self
                        .next_lease_wake_generation
                        .fetch_add(1, Ordering::Relaxed)
                        .wrapping_add(1);
                    let cancel = Arc::new(Notify::new());
                    let effective_claim_retry =
                        existing.claim_retry_attempt.max(claim_retry_attempt);
                    *existing = PendingLeaseWake {
                        deadline: new_deadline,
                        generation,
                        cancel: Arc::clone(&cancel),
                        claim_retry_attempt: effective_claim_retry,
                    };
                    (generation, cancel, effective_claim_retry)
                } else {
                    if claim_retry_attempt > existing.claim_retry_attempt {
                        existing.claim_retry_attempt = claim_retry_attempt;
                    }
                    return false;
                }
            } else {
                let generation = self
                    .next_lease_wake_generation
                    .fetch_add(1, Ordering::Relaxed)
                    .wrapping_add(1);
                let cancel = Arc::new(Notify::new());
                wakes.insert(
                    key.clone(),
                    PendingLeaseWake {
                        deadline: new_deadline,
                        generation,
                        cancel: Arc::clone(&cancel),
                        claim_retry_attempt,
                    },
                );
                (generation, cancel, claim_retry_attempt)
            }
        };
        let engine = self.clone();
        tokio::spawn(async move {
            struct PendingLeaseWakeGuard {
                wakes: Arc<StdMutex<HashMap<(OrgId, RoomId), PendingLeaseWake>>>,
                key: (OrgId, RoomId),
                generation: u64,
                evicted: bool,
            }
            impl PendingLeaseWakeGuard {
                fn evict(&mut self) -> Option<PendingLeaseWake> {
                    if !self.evicted {
                        let mut wakes = self.wakes.lock().unwrap_or_else(|e| e.into_inner());
                        self.evicted = true;
                        if wakes
                            .get(&self.key)
                            .is_some_and(|entry| entry.generation == self.generation)
                        {
                            return wakes.remove(&self.key);
                        }
                    }
                    None
                }
            }
            impl Drop for PendingLeaseWakeGuard {
                fn drop(&mut self) {
                    let _ = self.evict();
                }
            }

            let mut wake_guard = PendingLeaseWakeGuard {
                wakes: Arc::clone(&engine.pending_lease_wakes),
                key,
                generation,
                evicted: false,
            };

            let shutdown_fut = engine.shutdown_notify.notified();
            tokio::pin!(shutdown_fut);
            shutdown_fut.as_mut().enable();
            if engine.shutting_down.load(Ordering::SeqCst) {
                return;
            }
            tokio::select! {
                biased;
                _ = &mut shutdown_fut => {
                    return;
                }
                _ = cancel.notified() => {
                    return;
                }
                _ = tokio::time::sleep_until(new_deadline) => {}
            }

            // Evict right before checking/waking so idle/closed rooms never leak entries and a
            // newly scheduled wake or bounded retry can register cleanly. If a strictly earlier
            // wake superseded this generation at the same instant, `evict()` returns `None` and
            // we exit without running a duplicate wake check.
            let Some(evicted) = wake_guard.evict() else {
                return;
            };
            let effective_claim_retry_attempt =
                evicted.claim_retry_attempt.max(scheduled_claim_retry);

            if engine.shutting_down.load(Ordering::SeqCst) {
                return;
            }
            enum WakeCheckOutcome {
                Wake,
                Noop,
                BackendErr(OwnerError),
            }
            let backend = owner.backend();
            let check = match engine
                .load_comms_room_for_wake(backend.as_ref(), &org_id, &room_id)
                .await
            {
                Ok(Some(room)) if room.status == CommsRoomStatus::Active => {
                    match engine
                        .list_comms_turns_for_wake(backend.as_ref(), &org_id, &room_id)
                        .await
                    {
                        Ok(turns) => {
                            if turns.iter().any(|t| {
                                t.status == CommsTurnStatus::Queued
                                    || (t.status == CommsTurnStatus::Running
                                        && t.leased_until.is_some())
                            }) {
                                WakeCheckOutcome::Wake
                            } else {
                                WakeCheckOutcome::Noop
                            }
                        }
                        Err(err) => WakeCheckOutcome::BackendErr(err),
                    }
                }
                Ok(_) => WakeCheckOutcome::Noop,
                Err(err) => WakeCheckOutcome::BackendErr(err),
            };
            match check {
                WakeCheckOutcome::Wake => {
                    engine.ensure_room_worker_with_claim_retry(
                        owner,
                        auth,
                        ai_service,
                        chat_runtime,
                        hosts,
                        org_id,
                        room_id,
                        effective_claim_retry_attempt,
                    );
                }
                WakeCheckOutcome::Noop => {}
                WakeCheckOutcome::BackendErr(err) => {
                    if retry_attempt < MAX_LEASE_WAKE_RETRIES {
                        let next_attempt = retry_attempt + 1;
                        let retry_delay = engine.lease_wake_retry_delay(next_attempt);
                        tracing::warn!(
                            org_id = %org_id,
                            room_id = %room_id,
                            retry_attempt = next_attempt,
                            max_retries = MAX_LEASE_WAKE_RETRIES,
                            retry_delay_ms = retry_delay.as_millis() as u64,
                            error = ?err,
                            "comms room lease-expiry wake check failed; rescheduling bounded retry"
                        );
                        engine.schedule_lease_expiry_wake_attempt(
                            owner,
                            auth,
                            ai_service,
                            chat_runtime,
                            hosts,
                            org_id,
                            room_id,
                            retry_delay,
                            next_attempt,
                            effective_claim_retry_attempt,
                        );
                    } else {
                        tracing::warn!(
                            org_id = %org_id,
                            room_id = %room_id,
                            retry_attempt,
                            max_retries = MAX_LEASE_WAKE_RETRIES,
                            error = ?err,
                            "comms room lease-expiry wake check exhausted retries after backend errors"
                        );
                    }
                }
            }
        });
        true
    }

    fn effective_turn_lease_deadline(&self, running: &CommsTurnRecord) -> chrono::DateTime<Utc> {
        let lease_chrono = ChronoDuration::from_std(self.lease_duration())
            .unwrap_or_else(|_| ChronoDuration::seconds(180));
        let started = running.started_at.unwrap_or(running.created_at);
        let base_deadline = started + lease_chrono;
        match running.leased_until {
            Some(lu) if lu > base_deadline => lu,
            _ => base_deadline,
        }
    }

    fn remaining_remote_turn_lease(
        &self,
        key: &(OrgId, RoomId),
        running: &CommsTurnRecord,
        now: chrono::DateTime<Utc>,
    ) -> Option<Duration> {
        let is_local = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.get(key).is_some_and(|c| c.turn_id == running.id)
        };
        if is_local {
            return None;
        }
        let stale_deadline = self.effective_turn_lease_deadline(running);
        let remaining = (stale_deadline - now).to_std().unwrap_or(Duration::ZERO);
        let lease_dur = self.lease_duration();
        let max_delay = match self.approval_timeout {
            Some(t) => lease_dur.max(t.min(lease_dur).saturating_add(self.orphan_running_grace)),
            None => lease_dur,
        }
        .saturating_add(LEASE_WAKE_SAFETY_BUFFER);
        Some(
            remaining
                .saturating_add(LEASE_WAKE_SAFETY_BUFFER)
                .clamp(MIN_LEASE_WAKE_DELAY, max_delay.max(MIN_LEASE_WAKE_DELAY)),
        )
    }

    #[allow(clippy::too_many_arguments)]
    async fn drain_room_turns(
        &self,
        owner: OwnerService,
        auth: AuthService,
        ai_service: WorkspaceAiService,
        chat_runtime: ChatRuntimeEngine,
        hosts: HostService,
        org_id: OrgId,
        room_id: RoomId,
        mut slot_guard: RoomSlotGuard,
        mut claim_retry_attempt: u8,
    ) {
        let backend = owner.backend();
        let key = (org_id.clone(), room_id.clone());
        loop {
            let _claim = self.claims.subscribe();
            if self.shutting_down.load(Ordering::SeqCst) {
                break;
            }
            match self
                .claim_next_queued_comms_turn_for_worker(backend.as_ref(), &org_id, &room_id)
                .await
            {
                Ok(ClaimNextCommsTurnResult::Claimed { room, turn }) => {
                    claim_retry_attempt = 0;
                    self.execute_claimed_turn(
                        &owner,
                        &auth,
                        &ai_service,
                        &chat_runtime,
                        &hosts,
                        room,
                        turn,
                    )
                    .await;
                }
                Ok(ClaimNextCommsTurnResult::TurnLimitReached { room }) => {
                    claim_retry_attempt = 0;
                    let _ = self
                        .record_and_publish_event(
                            backend.as_ref(),
                            &org_id,
                            &room_id,
                            None,
                            "room_paused",
                            json!({
                                "room_id": room_id,
                                "status": room.status,
                                "pause_reason": room.pause_reason,
                                "turn_count": room.turn_count,
                                "turn_limit": room.turn_limit,
                            }),
                        )
                        .await;
                    match self
                        .release_slot_and_recheck_queued(
                            backend.as_ref(),
                            &org_id,
                            &room_id,
                            &mut slot_guard,
                        )
                        .await
                    {
                        RecheckOutcome::Resume => continue,
                        RecheckOutcome::ScheduleLeaseWake(delay) => {
                            self.schedule_lease_expiry_wake(
                                owner,
                                auth,
                                ai_service,
                                chat_runtime,
                                hosts,
                                org_id,
                                room_id,
                                delay,
                            );
                            break;
                        }
                        RecheckOutcome::ScheduleRetryWake => {
                            let retry_delay = self.lease_wake_retry_delay(1);
                            self.schedule_lease_expiry_wake_attempt(
                                owner,
                                auth,
                                ai_service,
                                chat_runtime,
                                hosts,
                                org_id,
                                room_id,
                                retry_delay,
                                1,
                                0,
                            );
                            break;
                        }
                        RecheckOutcome::Exit => break,
                    }
                }
                Ok(ClaimNextCommsTurnResult::NotActive) => {
                    claim_retry_attempt = 0;
                    match self
                        .release_slot_and_recheck_queued(
                            backend.as_ref(),
                            &org_id,
                            &room_id,
                            &mut slot_guard,
                        )
                        .await
                    {
                        RecheckOutcome::Resume => continue,
                        RecheckOutcome::ScheduleLeaseWake(delay) => {
                            self.schedule_lease_expiry_wake(
                                owner,
                                auth,
                                ai_service,
                                chat_runtime,
                                hosts,
                                org_id,
                                room_id,
                                delay,
                            );
                            break;
                        }
                        RecheckOutcome::ScheduleRetryWake => {
                            let retry_delay = self.lease_wake_retry_delay(1);
                            self.schedule_lease_expiry_wake_attempt(
                                owner,
                                auth,
                                ai_service,
                                chat_runtime,
                                hosts,
                                org_id,
                                room_id,
                                retry_delay,
                                1,
                                0,
                            );
                            break;
                        }
                        RecheckOutcome::Exit => break,
                    }
                }
                Ok(ClaimNextCommsTurnResult::Empty) => {
                    claim_retry_attempt = 0;
                    // Only recover a `running` turn absent from local `active_turns` if its
                    // effective lease deadline (`max(started_at + lease_duration, leased_until)`)
                    // has elapsed, so in a multi-replica PostgreSQL deployment one replica never
                    // kills another replica's live or approval-paused turn.
                    let now = Utc::now();
                    let orphaned_running = match backend.list_comms_turns(&org_id, &room_id).await {
                        Ok(turns) => turns.into_iter().find(|t| t.status == CommsTurnStatus::Running),
                        Err(err) => {
                            // Slot release below retries this read and schedules a retry wake
                            // if storage is still unavailable.
                            tracing::warn!(%room_id, error = ?err, "deferring comms orphan check");
                            None
                        }
                    }
                        .filter(|running| {
                            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
                            !map.get(&key).is_some_and(|c| c.turn_id == running.id)
                        });
                    if let Some(orphan) = orphaned_running {
                        let default_timeout_grace = ChronoDuration::from_std(self.lease_duration())
                            .unwrap_or_else(|_| ChronoDuration::seconds(180));
                        let error_msg = "Recovered stale running turn";
                        match backend
                            .fail_stale_running_comms_turn_if_expired(
                                &org_id,
                                &room_id,
                                &orphan.id,
                                now,
                                default_timeout_grace,
                                error_msg,
                            )
                            .await
                        {
                            Ok(true) => {
                                tracing::warn!(
                                    org_id = %org_id,
                                    room_id = %room_id,
                                    turn_id = %orphan.id,
                                    "recovered stale running comms turn past lease timeout"
                                );
                                self.cancel_orphaned_pending_comms_approval_cards_for_turn(
                                    backend.as_ref(),
                                    &ai_service,
                                    &org_id,
                                    &room_id,
                                    &orphan.id,
                                    &orphan.target_agent_id,
                                    error_msg,
                                    true,
                                )
                                .await;
                                if self
                                    .record_and_publish_event(
                                        backend.as_ref(),
                                        &org_id,
                                        &room_id,
                                        Some(orphan.id.clone()),
                                        "turn_failed",
                                        json!({
                                            "turn_id": orphan.id,
                                            "target_agent_id": orphan.target_agent_id,
                                            "status": CommsTurnStatus::Failed,
                                            "error_message": error_msg,
                                        }),
                                    )
                                    .await
                                    .is_ok()
                                {
                                    let _ = backend
                                        .prune_comms_turn_deltas(&org_id, &room_id, &orphan.id)
                                        .await;
                                }
                                continue;
                            }
                            Ok(false) => {
                                // Turn lease was renewed concurrently or turn already finished;
                                // fall through to recheck/schedule lease wake cleanly.
                            }
                            Err(err) => {
                                tracing::warn!(
                                    org_id = %org_id,
                                    room_id = %room_id,
                                    turn_id = %orphan.id,
                                    error = ?err,
                                    "failed to atomically recover stale running comms turn"
                                );
                            }
                        }
                    }

                    match self
                        .release_slot_and_recheck_queued(
                            backend.as_ref(),
                            &org_id,
                            &room_id,
                            &mut slot_guard,
                        )
                        .await
                    {
                        RecheckOutcome::Resume => continue,
                        RecheckOutcome::ScheduleLeaseWake(delay) => {
                            self.schedule_lease_expiry_wake(
                                owner,
                                auth,
                                ai_service,
                                chat_runtime,
                                hosts,
                                org_id,
                                room_id,
                                delay,
                            );
                            break;
                        }
                        RecheckOutcome::ScheduleRetryWake => {
                            let retry_delay = self.lease_wake_retry_delay(1);
                            self.schedule_lease_expiry_wake_attempt(
                                owner,
                                auth,
                                ai_service,
                                chat_runtime,
                                hosts,
                                org_id,
                                room_id,
                                retry_delay,
                                1,
                                0,
                            );
                            break;
                        }
                        RecheckOutcome::Exit => break,
                    }
                }
                Err(err) => {
                    slot_guard.release();
                    if self.shutting_down.load(Ordering::SeqCst) {
                        break;
                    }
                    if claim_retry_attempt < MAX_LEASE_WAKE_RETRIES {
                        let next_attempt = claim_retry_attempt + 1;
                        let retry_delay = self.lease_wake_retry_delay(next_attempt);
                        tracing::warn!(
                            org_id = %org_id,
                            room_id = %room_id,
                            claim_retry_attempt = next_attempt,
                            max_retries = MAX_LEASE_WAKE_RETRIES,
                            retry_delay_ms = retry_delay.as_millis() as u64,
                            error = ?err,
                            "comms room worker failed claiming next queued turn; scheduling bounded retry wake"
                        );
                        self.schedule_lease_expiry_wake_attempt(
                            owner,
                            auth,
                            ai_service,
                            chat_runtime,
                            hosts,
                            org_id,
                            room_id,
                            retry_delay,
                            0,
                            next_attempt,
                        );
                    } else {
                        tracing::warn!(
                            org_id = %org_id,
                            room_id = %room_id,
                            claim_retry_attempt,
                            max_retries = MAX_LEASE_WAKE_RETRIES,
                            error = ?err,
                            "comms room worker exhausted claim retries after persistent claim errors"
                        );
                    }
                    break;
                }
            }
        }
    }

    async fn requeue_on_shutdown(
        &self,
        backend: &dyn OwnerBackend,
        turn: &CommsTurnRecord,
    ) -> bool {
        if !self.shutting_down.load(Ordering::SeqCst) {
            return false;
        }
        for attempt in 0..3 {
            match backend.requeue_claimed_comms_turn(turn).await {
                Ok(_) => break,
                Err(err) => {
                    tracing::error!(turn_id = %turn.id, error = ?err, "failed to requeue comms turn during shutdown");
                    if attempt < 2 {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            }
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_claimed_turn(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        room: CommsRoomRecord,
        turn: CommsTurnRecord,
    ) {
        let claimed_at = tokio::time::Instant::now();
        let backend = owner.backend();
        let org_id = &room.org_id;
        let room_id = &room.id;

        let interrupt_flag = Arc::new(AtomicBool::new(false));
        let interrupt_reason: Arc<StdMutex<Option<String>>> = Arc::new(StdMutex::new(None));
        let wait_notify = Arc::new(Notify::new());
        let cancel_notify = Arc::new(Notify::new());
        let token_id_slot: Arc<StdMutex<Option<CredentialId>>> = Arc::new(StdMutex::new(None));
        let performed_room_action = Arc::new(AtomicBool::new(false));
        let key = (org_id.clone(), room_id.clone());
        {
            let mut active = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            active.insert(
                key.clone(),
                ActiveRoomTurnControl {
                    turn_id: turn.id.clone(),
                    provider: None,
                    interrupt_flag: Arc::clone(&interrupt_flag),
                    interrupt_reason: Arc::clone(&interrupt_reason),
                    wait_notify: Arc::clone(&wait_notify),
                    cancel_notify: Arc::clone(&cancel_notify),
                    token_id: Arc::clone(&token_id_slot),
                    performed_room_action: Arc::clone(&performed_room_action),
                    auth: auth.clone(),
                    backend: Arc::clone(backend),
                    ai_service: ai_service.clone(),
                },
            );
        }
        let _active_guard = ActiveRoomTurnGuard {
            active: Arc::clone(&self.active_turns),
            key: key.clone(),
        };

        let stop_on_shutdown = || self.requeue_on_shutdown(backend.as_ref(), &turn);
        if stop_on_shutdown().await {
            return;
        }

        // Re-read authoritative room status AFTER registering in `active_turns` so a concurrent
        // `pause_room` or `close_room` that raced between claim and registration is never missed.
        match backend.get_comms_room(org_id, room_id).await {
            Ok(Some(fresh_room)) if fresh_room.status == CommsRoomStatus::Active => {}
            Ok(Some(fresh_room)) => {
                let (status, event_type, reason) = if fresh_room.status.is_closed() {
                    (
                        CommsTurnStatus::Cancelled,
                        "turn_cancelled",
                        "Room closed before turn started".to_string(),
                    )
                } else {
                    (
                        CommsTurnStatus::Interrupted,
                        "turn_interrupted",
                        fresh_room
                            .pause_reason
                            .unwrap_or_else(|| "Room paused before turn started".to_string()),
                    )
                };
                self.finish_turn(
                    backend.as_ref(),
                    ai_service,
                    org_id,
                    room_id,
                    &turn,
                    status,
                    Some(reason),
                    event_type,
                )
                .await;
                return;
            }
            Ok(None) => {
                self.finish_turn(
                    backend.as_ref(),
                    ai_service,
                    org_id,
                    room_id,
                    &turn,
                    CommsTurnStatus::Cancelled,
                    Some("Room no longer exists".to_string()),
                    "turn_cancelled",
                )
                .await;
                return;
            }
            Err(_) => {
                self.finish_turn(
                    backend.as_ref(),
                    ai_service,
                    org_id,
                    room_id,
                    &turn,
                    CommsTurnStatus::Failed,
                    Some("Failed to verify room status before execution".to_string()),
                    "turn_failed",
                )
                .await;
                return;
            }
        }

        if stop_on_shutdown().await {
            return;
        }
        if interrupt_flag.load(Ordering::SeqCst) {
            let reason = interrupt_reason
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .unwrap_or_else(|| "Interrupted".to_string());
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Interrupted,
                Some(reason),
                "turn_interrupted",
            )
            .await;
            return;
        }

        macro_rules! read_turn {
            ($read:expr, $what:literal) => {
                match $read.await {
                    Ok(value) => value,
                    Err(err) => {
                        tracing::warn!(turn_id = %turn.id, error = ?err, "failed to load {}", $what);
                        self.finish_turn(backend.as_ref(), ai_service, org_id, room_id, &turn,
                            CommsTurnStatus::Failed, Some(concat!("Storage error loading ", $what).into()), "turn_failed").await;
                        return;
                    }
                }
            };
        }
        let Some(agent) = read_turn!(
            backend.get_agent(org_id, &turn.target_agent_id),
            "target agent"
        ) else {
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Cancelled,
                Some("Target agent no longer exists".to_string()),
                "turn_cancelled",
            )
            .await;
            return;
        };

        if agent.status() != AgentStatus::Active {
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Cancelled,
                Some("Target agent is paused or disabled".to_string()),
                "turn_cancelled",
            )
            .await;
            return;
        }

        // Acquire per-host concurrency slot via HostConcurrencyScheduler using the registered
        // `wait_notify` so Pause/Close wakes slot waiters immediately.
        let host_id = effective_agent_host_id(&agent);
        let db_limit = read_turn!(
            hosts.execution_limit(owner, org_id, &host_id),
            "host concurrency limit"
        );
        if stop_on_shutdown().await {
            return;
        }
        if interrupt_flag.load(Ordering::SeqCst) {
            let reason = interrupt_reason
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .unwrap_or_else(|| "Interrupted".to_string());
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Interrupted,
                Some(reason),
                "turn_interrupted",
            )
            .await;
            return;
        }
        // A host wait may outlive the claim. Never announce a start, mint a worker
        // token, or invoke a provider after losing the running turn.
        let lease = ChronoDuration::from_std(self.lease_duration())
            .unwrap_or_else(|_| ChronoDuration::seconds(180));
        let renew = || {
            self.renew_comms_turn_lease_with_retry(
                backend.as_ref(),
                org_id,
                room_id,
                &turn.id,
                lease,
            )
        };
        let heartbeat = |start| {
            maintain_turn_lease(
                turn.id.as_str(),
                start,
                self.lease_duration(),
                Duration::from_secs(30),
                renew,
            )
        };
        let fail_lease = || {
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Failed,
                Some("Unable to confirm comms turn lease before dispatch".into()),
                "turn_failed",
            )
        };
        let confirm_lease = async || {
            let renewed = renew().await;
            if stop_on_shutdown().await {
                return false;
            }
            if matches!(renewed, Ok(true)) {
                return true;
            }
            fail_lease().await;
            false
        };
        // Pin a single acquire future to retain FIFO position while renewing.
        let acquire =
            hosts
                .scheduler()
                .acquire(org_id.clone(), host_id, db_limit, Arc::clone(&wait_notify));
        let outcome = tokio::select! {
            biased;
            _ = heartbeat(claimed_at) => {
                if !stop_on_shutdown().await {
                    fail_lease().await;
                }
                return;
            }
            outcome = acquire => outcome,
        };
        if stop_on_shutdown().await {
            return;
        }
        let _host_permit = match outcome {
            HostSlotAcquireOutcome::Acquired(permit) => Some(permit),
            HostSlotAcquireOutcome::Interrupted => {
                let reason = interrupt_reason
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                    .unwrap_or_else(|| {
                        "Interrupted while waiting for host execution slot".to_string()
                    });
                self.finish_turn(
                    backend.as_ref(),
                    ai_service,
                    org_id,
                    room_id,
                    &turn,
                    CommsTurnStatus::Interrupted,
                    Some(reason),
                    "turn_interrupted",
                )
                .await;
                return;
            }
        };

        if interrupt_flag.load(Ordering::SeqCst)
            || !read_turn!(backend.get_comms_room(org_id, room_id), "room status")
                .is_some_and(|r| r.status == CommsRoomStatus::Active)
        {
            let reason = interrupt_reason
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .unwrap_or_else(|| "Interrupted".to_string());
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Interrupted,
                Some(reason),
                "turn_interrupted",
            )
            .await;
            return;
        }

        if !confirm_lease().await {
            return;
        }

        let agents = read_turn!(backend.list_agents_for_org(org_id), "agents");
        let teams = read_turn!(backend.list_teams_for_org(org_id), "teams");
        let agent_meta = read_turn!(
            backend.list_agent_metadata_for_org(org_id),
            "agent metadata"
        )
        .remove(agent.id());
        let participants = read_turn!(
            backend.list_comms_participants(org_id, room_id),
            "room participants"
        );
        if !participants.iter().any(|p| p.agent_id == *agent.id()) {
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Cancelled,
                Some("Target agent is no longer a participant in this room".to_string()),
                "turn_cancelled",
            )
            .await;
            return;
        }
        let messages = read_turn!(
            backend.list_comms_messages(org_id, room_id),
            "room messages"
        );

        let runtime_kind = agent.runtime();

        // Enforce org runtime model allowlist FAIL-CLOSED: any backend error verifying policy
        // must fail the turn rather than silently bypassing policy.
        let configured_model = agent_meta
            .as_ref()
            .and_then(|m| m.model.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match backend
            .get_org_runtime_model_policy(org_id, runtime_kind)
            .await
        {
            Ok(Some(policy)) if !policy.allowed_models.is_empty() => {
                let policy_err = match configured_model {
                    None => Some(format!(
                        "Organization model policy requires an explicitly allowlisted model for {}",
                        crate::db::runtime_kind_to_str(runtime_kind)
                    )),
                    Some(m)
                        if !crate::hosts::model_allowed_by_policy(m, &policy.allowed_models) =>
                    {
                        Some(format!(
                            "Model `{m}` is not permitted by the organization model policy"
                        ))
                    }
                    Some(_) => None,
                };
                if let Some(err_msg) = policy_err {
                    self.finish_turn(
                        backend.as_ref(),
                        ai_service,
                        org_id,
                        room_id,
                        &turn,
                        CommsTurnStatus::Failed,
                        Some(err_msg),
                        "turn_failed",
                    )
                    .await;
                    return;
                }
            }
            Ok(_) => {}
            Err(err) => {
                tracing::warn!(
                    org_id = %org_id,
                    room_id = %room_id,
                    turn_id = %turn.id,
                    error = ?err,
                    "failed to load organization runtime model policy; failing turn closed"
                );
                self.finish_turn(
                    backend.as_ref(),
                    ai_service,
                    org_id,
                    room_id,
                    &turn,
                    CommsTurnStatus::Failed,
                    Some("Failed to verify organization model policy".to_string()),
                    "turn_failed",
                )
                .await;
                return;
            }
        }

        // Resolve live HarnessProvider (supports BOTH Local Host AND linked remote dispatch-host!).
        let (live_provider, auth_err) = match hosts
            .resolve_harness_provider_for_agent(owner, org_id, &agent)
            .await
        {
            crate::hosts::ResolvedAgentHarness::Resolved(p) => (Some(p), None),
            crate::hosts::ResolvedAgentHarness::AuthRequired(msg) => (None, Some(msg)),
            crate::hosts::ResolvedAgentHarness::LegacyFallback => (
                chat_runtime.configured_provider_for_org(org_id, runtime_kind),
                None,
            ),
        };

        if let Some(err_msg) = auth_err {
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Failed,
                Some(err_msg),
                "turn_failed",
            )
            .await;
            return;
        }

        {
            let mut active = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ctrl) = active.get_mut(&key)
                && ctrl.turn_id == turn.id
            {
                ctrl.provider = live_provider.clone();
            }
        }

        if stop_on_shutdown().await {
            return;
        }
        if interrupt_flag.load(Ordering::SeqCst) {
            let reason = interrupt_reason
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .unwrap_or_else(|| "Interrupted".to_string());
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Interrupted,
                Some(reason),
                "turn_interrupted",
            )
            .await;
            return;
        }

        let Some(provider) = live_provider else {
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Failed,
                Some("No configured runtime harness provider available for agent".to_string()),
                "turn_failed",
            )
            .await;
            return;
        };

        // Mint short-lived per-turn ephemeral room-scoped worker token for dispatch-mcp
        // (strictly bound to `(room_id, turn_id)` and auto-revoked on drop or interrupt).
        let mut token_guard: Option<EphemeralCommsTokenGuard> = None;
        let mcp_bridge = if !interrupt_flag.load(Ordering::SeqCst)
            && provider.capabilities().supports_mcp
        {
            let label = format!("comms:{}:{}", room_id.as_str(), turn.id.as_str());
            match auth
                .issue_comms_turn_worker_token(
                    org_id.clone(),
                    agent.id().clone(),
                    room_id.clone(),
                    turn.id.clone(),
                    Some(label),
                    Some(EPHEMERAL_COMMS_MCP_TOKEN_TTL_SECS),
                )
                .await
            {
                Ok(issued) => {
                    let issued_token_id = issued.record.token_id.clone();
                    let mut guard =
                        EphemeralCommsTokenGuard::new(auth.clone(), issued_token_id.clone());
                    {
                        let mut slot = token_id_slot.lock().unwrap_or_else(|e| e.into_inner());
                        *slot = Some(issued_token_id);
                    }
                    if interrupt_flag.load(Ordering::SeqCst) {
                        {
                            let mut slot = token_id_slot.lock().unwrap_or_else(|e| e.into_inner());
                            slot.take();
                        }
                        guard.revoke_now().await;
                        None
                    } else {
                        let endpoint = owner.public_url().trim_end_matches('/').to_string();
                        let mut bridge = McpBridgeConfig::new(
                            endpoint,
                            RuntimeSecret::new(issued.bearer_token.expose().to_string()),
                        )
                        .with_comms_room_scoped(true);
                        let mut extra = BTreeMap::new();
                        extra.insert(
                            "DISPATCH_COMMS_ROOM_ID".to_string(),
                            room_id.as_str().to_string(),
                        );
                        extra.insert(
                            "DISPATCH_COMMS_TURN_ID".to_string(),
                            turn.id.as_str().to_string(),
                        );
                        extra.insert(
                            "DISPATCH_CHAT_AUTONOMY_MODE".to_string(),
                            ChatAutonomyMode::ApprovalRequired.as_str().to_string(),
                        );
                        if let Some(ref pid) = room.product_id {
                            extra.insert(
                                "DISPATCH_PRODUCT_ID".to_string(),
                                pid.as_str().to_string(),
                            );
                        }
                        if let Some(ref proj) = room.project_id {
                            extra.insert(
                                "DISPATCH_PROJECT_ID".to_string(),
                                proj.as_str().to_string(),
                            );
                        }
                        if let Some(ref tid) = room.ticket_id {
                            extra
                                .insert("DISPATCH_TICKET_ID".to_string(), tid.as_str().to_string());
                        }
                        bridge.extra_env = extra;
                        if bridge.validate().is_ok() {
                            token_guard = Some(guard);
                            Some(bridge)
                        } else {
                            {
                                let mut slot =
                                    token_id_slot.lock().unwrap_or_else(|e| e.into_inner());
                                slot.take();
                            }
                            guard.revoke_now().await;
                            None
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        room_id = %room_id,
                        error = ?err,
                        "failed to mint ephemeral comms worker token"
                    );
                    None
                }
            }
        } else {
            None
        };

        if interrupt_flag.load(Ordering::SeqCst) {
            if let Some(mut guard) = token_guard {
                guard.revoke_now().await;
            }
            let reason = interrupt_reason
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .unwrap_or_else(|| "Interrupted".to_string());
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Interrupted,
                Some(reason),
                "turn_interrupted",
            )
            .await;
            return;
        }

        let (workspace_context, prompt, history) = build_room_turn_prompt(
            ai_service,
            &room,
            &agent,
            &participants,
            &agents,
            &teams,
            &messages,
        );

        let (ev_tx, mut ev_rx) = mpsc::channel::<ChatTurnEvent>(64);
        let partial_acc = Arc::new(StdMutex::new(String::new()));
        let tool_calls_acc: Arc<StdMutex<Vec<Value>>> = Arc::new(StdMutex::new(Vec::new()));
        let declined_approvals_acc: Arc<StdMutex<Vec<String>>> =
            Arc::new(StdMutex::new(Vec::new()));
        let consumer_partial = Arc::clone(&partial_acc);
        let consumer_tools = Arc::clone(&tool_calls_acc);
        let consumer_declined = Arc::clone(&declined_approvals_acc);
        let consumer_engine = self.clone();
        let consumer_backend = Arc::clone(backend);
        let consumer_ai = ai_service.clone();
        let consumer_org = org_id.clone();
        let consumer_room = room_id.clone();
        let consumer_turn = turn.id.clone();
        let consumer_agent_id = agent.id().clone();

        let consumer = tokio::spawn(async move {
            let mut pending_delta = String::new();
            let mut flush_deadline: Option<tokio::time::Instant> = None;

            loop {
                let maybe_ev = if let Some(deadline) = flush_deadline {
                    tokio::select! {
                        biased;
                        ev = ev_rx.recv() => Some(ev),
                        _ = tokio::time::sleep_until(deadline) => None,
                    }
                } else {
                    Some(ev_rx.recv().await)
                };

                match maybe_ev {
                    None => {
                        flush_deadline = None;
                        if !pending_delta.is_empty() {
                            let chunk = std::mem::take(&mut pending_delta);
                            let _ = consumer_engine
                                .record_and_publish_event(
                                    consumer_backend.as_ref(),
                                    &consumer_org,
                                    &consumer_room,
                                    Some(consumer_turn.clone()),
                                    "delta_text",
                                    json!({
                                        "turn_id": consumer_turn,
                                        "target_agent_id": consumer_agent_id,
                                        "delta": chunk,
                                    }),
                                )
                                .await;
                        }
                    }
                    Some(None) => {
                        if !pending_delta.is_empty() {
                            let chunk = std::mem::take(&mut pending_delta);
                            let _ = consumer_engine
                                .record_and_publish_event(
                                    consumer_backend.as_ref(),
                                    &consumer_org,
                                    &consumer_room,
                                    Some(consumer_turn.clone()),
                                    "delta_text",
                                    json!({
                                        "turn_id": consumer_turn,
                                        "target_agent_id": consumer_agent_id,
                                        "delta": chunk,
                                    }),
                                )
                                .await;
                        }
                        break;
                    }
                    Some(Some(ev)) => match ev {
                        ChatTurnEvent::DeltaText { delta } => {
                            let (safe, _) = consumer_ai.redact_text(&delta);
                            {
                                let mut buf =
                                    consumer_partial.lock().unwrap_or_else(|e| e.into_inner());
                                buf.push_str(&safe);
                            }
                            pending_delta.push_str(&safe);
                            if pending_delta.len() >= COMMS_DELTA_FLUSH_MAX_BYTES {
                                flush_deadline = None;
                                let chunk = std::mem::take(&mut pending_delta);
                                let _ = consumer_engine
                                    .record_and_publish_event(
                                        consumer_backend.as_ref(),
                                        &consumer_org,
                                        &consumer_room,
                                        Some(consumer_turn.clone()),
                                        "delta_text",
                                        json!({
                                            "turn_id": consumer_turn,
                                            "target_agent_id": consumer_agent_id,
                                            "delta": chunk,
                                        }),
                                    )
                                    .await;
                            } else if flush_deadline.is_none() {
                                flush_deadline =
                                    Some(tokio::time::Instant::now() + COMMS_DELTA_FLUSH_INTERVAL);
                            }
                        }
                        ChatTurnEvent::ToolCallStarted {
                            call_id,
                            tool_name,
                            summary,
                        } => {
                            if !pending_delta.is_empty() {
                                flush_deadline = None;
                                let chunk = std::mem::take(&mut pending_delta);
                                let _ = consumer_engine
                                    .record_and_publish_event(
                                        consumer_backend.as_ref(),
                                        &consumer_org,
                                        &consumer_room,
                                        Some(consumer_turn.clone()),
                                        "delta_text",
                                        json!({
                                            "turn_id": consumer_turn,
                                            "target_agent_id": consumer_agent_id,
                                            "delta": chunk,
                                        }),
                                    )
                                    .await;
                            }
                            let safe_summary = summary
                                .map(|s| {
                                    let (redacted, _) = consumer_ai.redact_text(&s);
                                    truncate_utf8(redacted.replace('\0', "").trim(), 512)
                                })
                                .filter(|s| !s.is_empty());
                            let _ = consumer_engine
                                .record_and_publish_event(
                                    consumer_backend.as_ref(),
                                    &consumer_org,
                                    &consumer_room,
                                    Some(consumer_turn.clone()),
                                    "tool_call_started",
                                    json!({
                                        "turn_id": consumer_turn,
                                        "target_agent_id": consumer_agent_id,
                                        "call_id": call_id,
                                        "tool_name": tool_name,
                                        "summary": safe_summary,
                                    }),
                                )
                                .await;
                        }
                        ChatTurnEvent::ToolCallCompleted {
                            call_id,
                            tool_name,
                            succeeded,
                            summary,
                        } => {
                            if !pending_delta.is_empty() {
                                flush_deadline = None;
                                let chunk = std::mem::take(&mut pending_delta);
                                let _ = consumer_engine
                                    .record_and_publish_event(
                                        consumer_backend.as_ref(),
                                        &consumer_org,
                                        &consumer_room,
                                        Some(consumer_turn.clone()),
                                        "delta_text",
                                        json!({
                                            "turn_id": consumer_turn,
                                            "target_agent_id": consumer_agent_id,
                                            "delta": chunk,
                                        }),
                                    )
                                    .await;
                            }
                            let safe_summary = summary
                                .map(|s| {
                                    let (redacted, _) = consumer_ai.redact_text(&s);
                                    truncate_utf8(redacted.replace('\0', "").trim(), 512)
                                })
                                .filter(|s| !s.is_empty());
                            {
                                let mut list =
                                    consumer_tools.lock().unwrap_or_else(|e| e.into_inner());
                                if list.len() < 16 || (!succeeded && list.len() < 24) {
                                    list.push(json!({
                                        "tool_name": tool_name,
                                        "succeeded": succeeded,
                                        "summary": safe_summary,
                                    }));
                                }
                            }
                            let _ = consumer_engine
                                .record_and_publish_event(
                                    consumer_backend.as_ref(),
                                    &consumer_org,
                                    &consumer_room,
                                    Some(consumer_turn.clone()),
                                    "tool_call_completed",
                                    json!({
                                        "turn_id": consumer_turn,
                                        "target_agent_id": consumer_agent_id,
                                        "call_id": call_id,
                                        "tool_name": tool_name,
                                        "succeeded": succeeded,
                                        "summary": safe_summary,
                                    }),
                                )
                                .await;
                        }
                        ChatTurnEvent::ApprovalResolved {
                            approved: false,
                            resolution,
                            reason,
                            ..
                        } => {
                            let detail =
                                match reason.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                                    Some(r) => format!("{resolution}: {r}"),
                                    None => resolution,
                                };
                            let (safe_detail, _) = consumer_ai.redact_text(&detail);
                            let bounded = truncate_utf8(safe_detail.trim(), 160);
                            if !bounded.is_empty() {
                                let mut list =
                                    consumer_declined.lock().unwrap_or_else(|e| e.into_inner());
                                if list.len() < 8 {
                                    list.push(bounded);
                                }
                            }
                        }
                        _ => {}
                    },
                }
            }
        });

        let Ok(chat_sid) = ChatSessionId::new(room_id.as_str()) else {
            drop(ev_tx);
            let _ = consumer.await;
            if let Some(mut guard) = token_guard {
                guard.revoke_now().await;
            }
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Failed,
                Some("Invalid room identifier for harness execution".to_string()),
                "turn_failed",
            )
            .await;
            return;
        };
        let Ok(chat_tid) = ChatTurnId::new(turn.id.as_str()) else {
            drop(ev_tx);
            let _ = consumer.await;
            if let Some(mut guard) = token_guard {
                guard.revoke_now().await;
            }
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Failed,
                Some("Invalid turn identifier for harness execution".to_string()),
                "turn_failed",
            )
            .await;
            return;
        };

        // Multi-agent rooms run under `ApprovalRequired` with a live `CommsRoomApprovalBridge`:
        // verified room-scoped Dispatch MCP tools and safe read-only inspection are auto-approved,
        // while file edits, mutating commands, git pushes, and external actions require owner
        // approval (inline in `/comms` or in the Decision Inbox).
        let approval_bridge: Arc<dyn ChatApprovalBridge> = Arc::new(CommsRoomApprovalBridge {
            engine: self.clone(),
            backend: Arc::clone(backend),
            auth: auth.clone(),
            ai_service: ai_service.clone(),
            org_id: org_id.clone(),
            room: room.clone(),
            turn_id: turn.id.clone(),
            target_agent_id: agent.id().clone(),
            approval_timeout: self.approval_timeout,
            interrupt_flag: Arc::clone(&interrupt_flag),
            interrupt_reason: Arc::clone(&interrupt_reason),
            token_id_slot: Arc::clone(&token_id_slot),
        });
        let provider_req = ChatProviderTurnRequest {
            org_id: org_id.clone(),
            session_id: chat_sid.clone(),
            turn_id: chat_tid.clone(),
            turn_seq: i64::from(room.turn_count.max(1)),
            agent_id: agent.id().clone(),
            agent_name: agent.name().to_string(),
            agent_role: agent.role().to_string(),
            model: agent_meta.as_ref().and_then(|m| m.model.clone()),
            profile: agent_meta.as_ref().and_then(|m| m.profile.clone()),
            prompt,
            workspace_context,
            history,
            effective_autonomy: ChatAutonomyMode::ApprovalRequired,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge,
            timeout: self.turn_timeout,
            approval_bridge: Some(approval_bridge),
            approval_timeout: self.approval_timeout,
        };

        // Token provisioning and provider setup can also outlive the lease.
        let renewal_started = tokio::time::Instant::now();
        if stop_on_shutdown().await || !confirm_lease().await {
            drop(ev_tx);
            let _ = consumer.await;
            if let Some(mut guard) = token_guard {
                guard.revoke_now().await;
            }
            return;
        }

        // Arm `cancel_notify` BEFORE checking `interrupt_flag` so no Pause/Close notification
        // can be missed, and race `provider.run_turn` against `cancel_notify` via `select!`.
        let run_result = {
            let cancelled = cancel_notify.notified();
            tokio::pin!(cancelled);
            cancelled.as_mut().enable();
            if interrupt_flag.load(Ordering::SeqCst) {
                drop(ev_tx);
                None
            } else {
                let _ = self
                    .record_and_publish_event(
                        backend.as_ref(),
                        org_id,
                        room_id,
                        Some(turn.id.clone()),
                        "turn_started",
                        json!({
                            "turn_id": turn.id,
                            "target_agent_id": agent.id(),
                            "target_agent_name": agent.name(),
                            "runtime_kind": runtime_kind,
                            "turn_count": room.turn_count,
                            "turn_limit": room.turn_limit,
                        }),
                    )
                    .await;

                // Keep the advisory-lock session active during long provider calls,
                // including calls that never enter an approval wait.
                tokio::select! {
                    biased;
                    _ = &mut cancelled => {
                        let reason = interrupt_reason
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clone()
                            .unwrap_or_else(|| "Interrupted".to_string());
                        let _ = provider.interrupt_turn(&chat_sid, &chat_tid, &reason).await;
                        None
                    }
                    _ = heartbeat(renewal_started) => {
                        let reason = "Lost comms turn lease during execution";
                        *interrupt_reason.lock().unwrap_or_else(|e| e.into_inner()) = Some(reason.into());
                        interrupt_flag.store(true, Ordering::SeqCst);
                        let _ = provider.interrupt_turn(&chat_sid, &chat_tid, reason).await;
                        None
                    }
                    res = provider.run_turn(provider_req, ev_tx) => Some(res),
                }
            }
        };

        let _ = consumer.await;
        {
            let mut slot = token_id_slot.lock().unwrap_or_else(|e| e.into_inner());
            slot.take();
        }
        if let Some(mut guard) = token_guard {
            guard.revoke_now().await;
        }

        if interrupt_flag.load(Ordering::SeqCst) || run_result.is_none() {
            let reason = interrupt_reason
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .unwrap_or_else(|| "Interrupted".to_string());
            self.finish_turn(
                backend.as_ref(),
                ai_service,
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Interrupted,
                Some(reason),
                "turn_interrupted",
            )
            .await;
            return;
        }

        match run_result.expect("checked is_some above") {
            Ok(output) => {
                if output.interrupted {
                    self.finish_turn(
                        backend.as_ref(),
                        ai_service,
                        org_id,
                        room_id,
                        &turn,
                        CommsTurnStatus::Interrupted,
                        Some("Turn interrupted".to_string()),
                        "turn_interrupted",
                    )
                    .await;
                    return;
                }

                // Check strictly whether THIS specific turn already posted a room message via
                // `post_room_message` so concurrent messages from other turns never suppress it.
                let latest_messages = read_turn!(
                    backend.list_comms_messages(org_id, room_id),
                    "posted room messages"
                );
                let already_posted = latest_messages
                    .iter()
                    .any(|m| m.turn_id.as_ref() == Some(&turn.id));
                let mut posted_this_turn = already_posted;

                if !posted_this_turn {
                    let buffered = partial_acc
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone();
                    let raw_text = output
                        .final_text
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or(buffered);
                    let trimmed = raw_text.trim();
                    if !trimmed.is_empty()
                        && read_turn!(backend.get_comms_room(org_id, room_id), "room status")
                            .is_some_and(|r| r.status == CommsRoomStatus::Active)
                    {
                        let (safe_text, _) = ai_service.redact_text(trimmed);
                        let bounded = truncate_utf8(
                            safe_text.trim(),
                            dispatch_core::MAX_COMMS_MESSAGE_CONTENT_LEN,
                        );
                        if !bounded.trim().is_empty() {
                            let tools_vec = tool_calls_acc
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .clone();
                            let tool_summary_json = if tools_vec.is_empty() {
                                None
                            } else {
                                Some(json!({ "tools": tools_vec }))
                            };
                            let latest_participants = read_turn!(
                                backend.list_comms_participants(org_id, room_id),
                                "current participants"
                            );
                            let latest_agents =
                                read_turn!(backend.list_agents_for_org(org_id), "current agents");
                            let fallback_mentions = extract_fallback_mentioned_agent_ids(
                                &bounded,
                                agent.id(),
                                &latest_participants,
                                &latest_agents,
                            );
                            let append = async {
                                let msg_id = RoomMessageId::new(generate_hex_id("rmsg_")?)
                                    .map_err(|_| OwnerError::Internal)?;
                                let turn_inputs = build_comms_turn_inputs(
                                    org_id,
                                    room_id,
                                    &msg_id,
                                    &fallback_mentions,
                                )?;
                                let message = AppendCommsMessageInput {
                                    id: msg_id,
                                    org_id: org_id.clone(),
                                    room_id: room_id.clone(),
                                    sender_kind: CommsMessageSenderKind::Agent,
                                    sender_agent_id: Some(agent.id().clone()),
                                    turn_id: Some(turn.id.clone()),
                                    content: bounded,
                                    mentioned_agent_ids: fallback_mentions.clone(),
                                    model: output.model.clone(),
                                    tool_summary_json,
                                    resume_from_owner_input: false,
                                    expected_escalation_card_id: None,
                                    require_no_escalation_card: false,
                                    allow_non_active_for_close: false,
                                    delivery_events: Vec::new(),
                                };
                                // Keep the same idempotency key if the advisory session
                                // disconnected between the last heartbeat and this write.
                                let save = || {
                                    backend.append_comms_message_and_enqueue_turns_checked(
                                        &message,
                                        &turn_inputs,
                                        Some(&turn),
                                    )
                                };
                                let mut result = save().await;
                                for delay in [50, 150] {
                                    if !matches!(result, Err(OwnerError::ServiceUnavailable(_))) {
                                        break;
                                    }
                                    tokio::time::sleep(Duration::from_millis(delay)).await;
                                    result = save().await;
                                }
                                result
                            };
                            let append_res = match append.await {
                                Ok(result) => result,
                                Err(err) => {
                                    tracing::warn!(turn_id = %turn.id, error = ?err, "failed to save comms reply");
                                    self.finish_turn(
                                        backend.as_ref(),
                                        ai_service,
                                        org_id,
                                        room_id,
                                        &turn,
                                        CommsTurnStatus::Failed,
                                        Some(format!("Failed to save room reply ({err})")),
                                        "turn_failed",
                                    )
                                    .await;
                                    return;
                                }
                            };
                            posted_this_turn = true;
                            let msg_item = format_message_item(&append_res.message, &latest_agents);
                            let _ = self
                                .record_and_publish_event(
                                    backend.as_ref(),
                                    org_id,
                                    room_id,
                                    Some(turn.id.clone()),
                                    "message_posted",
                                    json!({ "message": msg_item }),
                                )
                                .await;
                            // Mirror `post_message_internal`: ensure a room worker drains
                            // newly queued mention turns (which atomically enforces
                            // `turn_limit` and auto-pauses with `TurnLimitReached` when
                            // the limit is reached).
                            if !fallback_mentions.is_empty()
                                && append_res.room.status == CommsRoomStatus::Active
                            {
                                self.ensure_room_worker(
                                    owner.clone(),
                                    auth.clone(),
                                    ai_service.clone(),
                                    chat_runtime.clone(),
                                    hosts.clone(),
                                    org_id.clone(),
                                    room_id.clone(),
                                );
                            }
                        }
                    }
                }

                if !posted_this_turn {
                    let recorded_room_action = performed_room_action.load(Ordering::SeqCst);
                    let room_no_longer_active = if recorded_room_action {
                        false
                    } else {
                        read_turn!(backend.get_comms_room(org_id, room_id), "room status")
                            .is_none_or(|room| room.status != CommsRoomStatus::Active)
                    };

                    // Multi-replica fallback: if a worker MCP room action (such as inviting a
                    // participant) landed on a different server replica, the in-process
                    // `performed_room_action` AtomicBool will remain false; run a targeted
                    // existence check for this turn's room-action events before failing closed.
                    let persisted_room_action = if recorded_room_action || room_no_longer_active {
                        false
                    } else {
                        read_turn!(
                            backend.has_comms_turn_room_action_event(org_id, room_id, &turn.id),
                            "room actions"
                        )
                    };

                    if !recorded_room_action && !room_no_longer_active && !persisted_room_action {
                        let tools_snapshot = tool_calls_acc
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clone();
                        let declined_snapshot = declined_approvals_acc
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clone();
                        let err_msg = build_silent_empty_turn_error_message(
                            ai_service,
                            &tools_snapshot,
                            &declined_snapshot,
                        );
                        self.finish_turn(
                            backend.as_ref(),
                            ai_service,
                            org_id,
                            room_id,
                            &turn,
                            CommsTurnStatus::Failed,
                            Some(err_msg),
                            "turn_failed",
                        )
                        .await;
                        return;
                    }
                }

                self.finish_turn(
                    backend.as_ref(),
                    ai_service,
                    org_id,
                    room_id,
                    &turn,
                    CommsTurnStatus::Completed,
                    None,
                    "turn_completed",
                )
                .await;
            }
            Err(err) => {
                let (safe_err, _) = ai_service.redact_text(&err.to_string());
                let bounded_err = truncate_utf8(&safe_err, 512);
                self.finish_turn(
                    backend.as_ref(),
                    ai_service,
                    org_id,
                    room_id,
                    &turn,
                    CommsTurnStatus::Failed,
                    Some(bounded_err),
                    "turn_failed",
                )
                .await;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_turn(
        &self,
        backend: &dyn OwnerBackend,
        ai_service: &WorkspaceAiService,
        org_id: &OrgId,
        room_id: &RoomId,
        turn: &CommsTurnRecord,
        status: CommsTurnStatus,
        error_message: Option<String>,
        event_type: &str,
    ) {
        self.finish_turn_with_reconcile(
            backend,
            ai_service,
            org_id,
            room_id,
            turn,
            status,
            error_message,
            event_type,
            false,
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_turn_with_reconcile(
        &self,
        backend: &dyn OwnerBackend,
        ai_service: &WorkspaceAiService,
        org_id: &OrgId,
        room_id: &RoomId,
        turn: &CommsTurnRecord,
        status: CommsTurnStatus,
        error_message: Option<String>,
        event_type: &str,
        reconcile_unresolved_events: bool,
    ) -> bool {
        let mut input = CompleteCommsTurnInput {
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            turn_id: turn.id.clone(),
            status,
            error_message,
        };
        let mut final_event = event_type;
        let mut attempts = 0;
        let committed = loop {
            match backend
                .transition_comms_turn(&input, reconcile_unresolved_events)
                .await
            {
                Ok(Some((stored, true))) if stored.status == input.status => break stored,
                // A different worker owns the outcome, including a same-status winner.
                Ok(_) => return false,
                Err(err) => {
                    tracing::error!(turn_id = %turn.id, error = ?err, "comms turn commit failed");
                    attempts += 1;
                    match attempts {
                        1 => tokio::time::sleep(Duration::from_millis(25)).await,
                        2 => {
                            input.status = CommsTurnStatus::Failed;
                            input.error_message = Some("Turn finalization failed".into());
                            final_event = "turn_failed";
                        }
                        _ => return false,
                    }
                }
            }
        };
        let final_status = committed.status;
        let final_error = committed.error_message;
        let cleanup_reason = final_error.as_deref().unwrap_or(match final_status {
            CommsTurnStatus::Completed => "Turn completed before approval resolution",
            CommsTurnStatus::Interrupted => "Turn interrupted before approval resolution",
            CommsTurnStatus::Cancelled => "Turn cancelled before approval resolution",
            _ => "Turn ended before approval resolution",
        });
        self.cancel_orphaned_pending_comms_approval_cards_for_turn(
            backend,
            ai_service,
            org_id,
            room_id,
            &turn.id,
            &turn.target_agent_id,
            cleanup_reason,
            reconcile_unresolved_events,
        )
        .await;
        match self
            .record_and_publish_event(
                backend,
                org_id,
                room_id,
                Some(turn.id.clone()),
                final_event,
                json!({
                    "turn_id": turn.id,
                    "target_agent_id": turn.target_agent_id,
                    "status": final_status,
                    "error_message": final_error,
                }),
            )
            .await
        {
            Ok(_) => {
                // Prune persisted `delta_text` rows ONLY AFTER the terminal lifecycle event
                // succeeds so `MAX(seq)` stays strictly monotonic and can never regress.
                let _ = backend
                    .prune_comms_turn_deltas(org_id, room_id, &turn.id)
                    .await;
            }
            Err(err) => {
                tracing::warn!(
                    org_id = %org_id,
                    room_id = %room_id,
                    turn_id = %turn.id,
                    error = ?err,
                    "skipping delta_text pruning because terminal lifecycle event insert failed"
                );
            }
        }
        true
    }

    /// Releases `slot_guard` and performs a single race-free recheck to verify whether the room
    /// became `Active` with queued turns while the worker was exiting:
    /// - If no `Running` turn exists, reacquires the slot and returns `RecheckOutcome::Resume`.
    /// - If a remote replica holds a `Running` turn while queued turns remain, returns
    ///   `RecheckOutcome::ScheduleLeaseWake(delay)` so a single bounded delayed wake recovers
    ///   the room automatically if the peer replica crashes before completing its turn.
    /// - If a transient backend error occurs during the recheck, returns
    ///   `RecheckOutcome::ScheduleRetryWake` so a bounded retry wake prevents dropping queued
    ///   turns.
    async fn release_slot_and_recheck_queued(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
        slot_guard: &mut RoomSlotGuard,
    ) -> RecheckOutcome {
        slot_guard.release();
        if self.shutting_down.load(Ordering::SeqCst) {
            return RecheckOutcome::Exit;
        }
        let key = (org_id.clone(), room_id.clone());
        let outcome = match self
            .load_comms_room_for_wake(backend, org_id, room_id)
            .await
        {
            Ok(Some(room)) if room.status == CommsRoomStatus::Active => {
                match self
                    .list_comms_turns_for_wake(backend, org_id, room_id)
                    .await
                {
                    Ok(turns) => {
                        let has_queued = turns.iter().any(|t| t.status == CommsTurnStatus::Queued);
                        if let Some(running) = turns.iter().find(|t| {
                            t.status == CommsTurnStatus::Running
                                && (has_queued || t.leased_until.is_some())
                        }) {
                            if let Some(delay) =
                                self.remaining_remote_turn_lease(&key, running, Utc::now())
                            {
                                RecheckOutcome::ScheduleLeaseWake(delay)
                            } else {
                                RecheckOutcome::Exit
                            }
                        } else if has_queued {
                            RecheckOutcome::Resume
                        } else {
                            RecheckOutcome::Exit
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            org_id = %org_id,
                            room_id = %room_id,
                            error = ?err,
                            "comms room recheck failed listing turns; scheduling bounded retry wake"
                        );
                        RecheckOutcome::ScheduleRetryWake
                    }
                }
            }
            Ok(_) => RecheckOutcome::Exit,
            Err(err) => {
                tracing::warn!(
                    org_id = %org_id,
                    room_id = %room_id,
                    error = ?err,
                    "comms room recheck failed loading room; scheduling bounded retry wake"
                );
                RecheckOutcome::ScheduleRetryWake
            }
        };
        if !matches!(outcome, RecheckOutcome::Resume) {
            return outcome;
        }
        let reacquired = {
            let mut slots = self.room_slots.lock().unwrap_or_else(|e| e.into_inner());
            slots.insert(key)
        };
        if reacquired {
            slot_guard.released = false;
            RecheckOutcome::Resume
        } else {
            RecheckOutcome::Exit
        }
    }

    fn publish_persisted_events(&self, events: &[CommsEventRecord]) {
        for rec in events {
            self.publish_event(CommsStreamEvent {
                org_id: rec.org_id.clone(),
                room_id: rec.room_id.clone(),
                seq: Some(rec.seq),
                turn_id: rec.turn_id.clone(),
                event_type: rec.event_type.clone(),
                payload_json: rec.payload_json.clone(),
                created_at: rec.created_at,
            });
        }
    }

    async fn record_and_publish_event(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: Option<RoomTurnId>,
        event_type: &str,
        payload_json: Value,
    ) -> Result<CommsEventRecord, OwnerError> {
        // Serialize durable event append + broadcast per room so SSE observers always receive
        // events for a given room in strictly monotonic `seq` order, while storing Weak handles
        // with RAII pruning so idle/closed rooms never leak entries in `room_event_locks`.
        // Declare `_lock_prune_guard` BEFORE `room_lock` so LIFO drop releases `_guard`, then
        // `room_lock` (strong count -> 0), and finally prunes the map entry.
        let lock_key = (org_id.clone(), room_id.clone());
        let _lock_prune_guard = RoomEventLockGuard {
            locks: Arc::clone(&self.room_event_locks),
            key: lock_key.clone(),
        };
        let room_lock = {
            let mut locks = self
                .room_event_locks
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = locks.get(&lock_key).and_then(Weak::upgrade) {
                existing
            } else {
                let created = Arc::new(tokio::sync::Mutex::new(()));
                locks.insert(lock_key, Arc::downgrade(&created));
                created
            }
        };
        let _guard = room_lock.lock().await;
        let rec = backend
            .append_comms_event(&AppendCommsEventInput {
                org_id: org_id.clone(),
                room_id: room_id.clone(),
                turn_id,
                event_type: event_type.to_string(),
                payload_json,
            })
            .await?;
        self.publish_event(CommsStreamEvent {
            org_id: rec.org_id.clone(),
            room_id: rec.room_id.clone(),
            seq: Some(rec.seq),
            turn_id: rec.turn_id.clone(),
            event_type: rec.event_type.clone(),
            payload_json: rec.payload_json.clone(),
            created_at: rec.created_at,
        });
        Ok(rec)
    }

    // -----------------------------------------------------------------------
    // Read / Projection Helpers
    // -----------------------------------------------------------------------

    async fn load_room_detail(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<CommsRoomDetailResponse, OwnerError> {
        let Some(room) = backend.get_comms_room(org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let agents = backend.list_agents_for_org(org_id).await?;
        let teams = backend.list_teams_for_org(org_id).await?;
        let participants_raw = backend.list_comms_participants(org_id, room_id).await?;
        let messages_raw = backend.list_comms_messages(org_id, room_id).await?;
        let turns_raw = backend.list_comms_turns(org_id, room_id).await?;
        let events_raw = backend
            .list_comms_events_filtered(org_id, room_id, 0, true, MAX_ROOM_DETAIL_EVENTS)
            .await?;
        let questions = backend
            .list_agent_questions_for_room(org_id, room_id)
            .await?;
        let pending_question_count = u32::try_from(
            questions
                .iter()
                .filter(|q| q.status == AgentQuestionStatus::Pending)
                .count(),
        )
        .unwrap_or(u32::MAX);
        let pending_approval_count = backend
            .count_pending_comms_approvals_for_room(org_id, room_id)
            .await?;

        let active_turn_count = turns_raw.iter().filter(|t| t.status.is_active()).count() as u64;
        let latest = messages_raw.last();
        let summary = assemble_room_summary(
            &room,
            &participants_raw,
            &agents,
            &teams,
            latest,
            messages_raw.len() as u64,
            active_turn_count,
            pending_question_count,
            pending_approval_count,
        );

        let participants = participants_raw
            .iter()
            .map(|p| format_participant_item(p, &agents, &teams))
            .collect();
        let messages = messages_raw
            .iter()
            .map(|m| format_message_item(m, &agents))
            .collect();
        let turns = turns_raw
            .iter()
            .map(|t| format_turn_item(t, &agents))
            .collect();
        let events = events_raw
            .into_iter()
            .map(|e| CommsEventItem {
                org_id: e.org_id,
                room_id: e.room_id,
                seq: e.seq,
                turn_id: e.turn_id,
                event_type: e.event_type,
                payload_json: e.payload_json,
                created_at: e.created_at,
            })
            .collect();

        Ok(CommsRoomDetailResponse {
            room: summary,
            participants,
            messages,
            turns,
            events,
            questions,
        })
    }

    async fn build_single_room_summary(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room: &CommsRoomRecord,
    ) -> Result<CommsRoomSummary, OwnerError> {
        let agents = backend.list_agents_for_org(org_id).await?;
        let teams = backend.list_teams_for_org(org_id).await?;
        let participants = backend.list_comms_participants(org_id, &room.id).await?;
        let messages = backend.list_comms_messages(org_id, &room.id).await?;
        let turns = backend.list_comms_turns(org_id, &room.id).await?;
        let questions = backend
            .list_agent_questions_for_room(org_id, &room.id)
            .await?;
        let pending_question_count = u32::try_from(
            questions
                .iter()
                .filter(|q| q.status == AgentQuestionStatus::Pending)
                .count(),
        )
        .unwrap_or(u32::MAX);
        let pending_approval_count = backend
            .count_pending_comms_approvals_for_room(org_id, &room.id)
            .await?;
        let active_turn_count = turns.iter().filter(|t| t.status.is_active()).count() as u64;
        Ok(assemble_room_summary(
            room,
            &participants,
            &agents,
            &teams,
            messages.last(),
            messages.len() as u64,
            active_turn_count,
            pending_question_count,
            pending_approval_count,
        ))
    }

    pub async fn build_room_summaries(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        rooms: &[CommsRoomRecord],
    ) -> Result<Vec<CommsRoomSummary>, OwnerError> {
        Self::summarize_rooms(backend, org_id, rooms).await
    }

    async fn summarize_rooms(
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        rooms: &[CommsRoomRecord],
    ) -> Result<Vec<CommsRoomSummary>, OwnerError> {
        if rooms.is_empty() {
            return Ok(Vec::new());
        }
        let agents = backend.list_agents_for_org(org_id).await?;
        let teams = backend.list_teams_for_org(org_id).await?;
        let all_participants = backend.list_comms_participants_for_org(org_id).await?;
        let latest_by_room = backend.list_latest_comms_messages_for_org(org_id).await?;
        let active_turns = backend.list_active_comms_turns().await?;
        let pending_questions = backend.list_pending_agent_questions_for_org(org_id).await?;
        let pending_approvals_by_room = backend
            .list_pending_comms_approval_counts_for_org(org_id)
            .await?;

        let mut participants_by_room: HashMap<&RoomId, Vec<&CommsParticipantRecord>> =
            HashMap::new();
        for p in &all_participants {
            participants_by_room.entry(&p.room_id).or_default().push(p);
        }
        let mut active_turns_by_room: HashMap<&RoomId, u64> = HashMap::new();
        for t in &active_turns {
            if &t.org_id == org_id && t.status.is_active() {
                *active_turns_by_room.entry(&t.room_id).or_default() += 1;
            }
        }
        let mut pending_questions_by_room: HashMap<&RoomId, u32> = HashMap::new();
        for q in &pending_questions {
            if let Some(ref rid) = q.comms_room_id {
                let entry = pending_questions_by_room.entry(rid).or_default();
                *entry = entry.saturating_add(1);
            }
        }

        let mut out = Vec::with_capacity(rooms.len());
        for room in rooms {
            let parts: Vec<CommsParticipantRecord> = participants_by_room
                .get(&room.id)
                .map(|v| v.iter().copied().cloned().collect())
                .unwrap_or_default();
            let (latest_msg, msg_count) = match latest_by_room.get(&room.id) {
                Some((m, count)) => (Some(m), *count),
                None => (None, 0),
            };
            let active_count = active_turns_by_room.get(&room.id).copied().unwrap_or(0);
            let pending_q_count = pending_questions_by_room
                .get(&room.id)
                .copied()
                .unwrap_or(0);
            let pending_a_count = pending_approvals_by_room
                .get(&room.id)
                .copied()
                .unwrap_or(0);
            out.push(assemble_room_summary(
                room,
                &parts,
                &agents,
                &teams,
                latest_msg,
                msg_count,
                active_count,
                pending_q_count,
                pending_a_count,
            ));
        }
        Ok(out)
    }
}

// ---------------------------------------------------------------------------
// Formatting, Prompt Construction & Roster Helpers
// ---------------------------------------------------------------------------

fn extract_comms_approval_decision_from_card(
    record: &DecisionCardRecord,
) -> Option<(ChatApprovalDecision, bool, String, Option<String>)> {
    if record.card.is_pending() {
        return None;
    }
    let (approved, resolution_label, rejection_reason) =
        match record.card.resolution().map(|r| &r.resolution) {
            Some(DecisionResolution::Approved { .. }) => (true, "approved".to_string(), None),
            Some(DecisionResolution::ExactPlanApproved { .. }) => {
                (true, "exact_plan_approved".to_string(), None)
            }
            Some(DecisionResolution::Answered { answer }) => {
                let is_explicit_accept = record
                    .inbox_metadata
                    .get("resolution_action")
                    .and_then(Value::as_str)
                    == Some("accept");
                let selected_outcome = record
                    .inbox_metadata
                    .get("resolution_selected_option")
                    .and_then(Value::as_str)
                    .and_then(|opt| {
                        record
                            .inbox_metadata
                            .get("option_outcomes")
                            .and_then(Value::as_object)
                            .and_then(|outcomes| outcomes.get(opt))
                            .and_then(Value::as_str)
                    });
                let selected_is_approve =
                    selected_outcome.is_some_and(|o| o.eq_ignore_ascii_case("approve"));
                let selected_is_reject = selected_outcome.is_some_and(|o| {
                    o.eq_ignore_ascii_case("reject") || o.eq_ignore_ascii_case("defer")
                });
                // Positive allowlist: approve ONLY when `resolution_selected_option` explicitly
                // maps to `"approve"` in `option_outcomes`, OR `resolution_action` is explicitly
                // `"accept"` (and does not conflict with a reject/defer option outcome).
                if selected_is_approve || (is_explicit_accept && !selected_is_reject) {
                    (true, "answered".to_string(), None)
                } else {
                    let reason = record
                        .inbox_metadata
                        .get("resolution_note")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| answer.clone());
                    (false, "rejected".to_string(), Some(reason))
                }
            }
            Some(DecisionResolution::EscalationResolved { note }) => {
                (false, "escalation_resolved".to_string(), Some(note.clone()))
            }
            Some(DecisionResolution::HoldReconciled { note, .. }) => {
                (false, "hold_reconciled".to_string(), Some(note.clone()))
            }
            Some(DecisionResolution::Rejected { reason }) => {
                (false, "rejected".to_string(), Some(reason.clone()))
            }
            Some(DecisionResolution::Superseded { reason }) => {
                (false, "superseded".to_string(), Some(reason.clone()))
            }
            Some(DecisionResolution::Expired) => (false, "expired".to_string(), None),
            None => return None,
        };

    let safe_rejection_reason = rejection_reason.as_deref().and_then(|r| {
        let redacted =
            String::from_utf8_lossy(&Redactor::new().redact_str(r).redacted_bytes).into_owned();
        let clean = truncate_utf8(redacted.replace('\0', "").trim(), 512);
        (!clean.is_empty()).then_some(clean)
    });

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

    Some((decision, approved, resolution_label, safe_rejection_reason))
}

struct CommsRoomApprovalBridge {
    engine: CommsRuntimeEngine,
    backend: Arc<dyn OwnerBackend>,
    auth: AuthService,
    ai_service: WorkspaceAiService,
    org_id: OrgId,
    room: CommsRoomRecord,
    turn_id: RoomTurnId,
    target_agent_id: AgentId,
    approval_timeout: Option<Duration>,
    interrupt_flag: Arc<AtomicBool>,
    interrupt_reason: Arc<StdMutex<Option<String>>>,
    token_id_slot: Arc<StdMutex<Option<CredentialId>>>,
}

impl CommsRoomApprovalBridge {
    fn lease_extension_chrono(&self) -> ChronoDuration {
        let lease_dur = self.engine.lease_duration();
        let base_extension = match self.approval_timeout {
            Some(t) => lease_dur.max(
                t.min(lease_dur)
                    .saturating_add(self.engine.orphan_running_grace),
            ),
            None => lease_dur,
        };
        let lease_extension = base_extension.saturating_add(ROOM_APPROVAL_LEASE_HEARTBEAT_INTERVAL);
        ChronoDuration::from_std(lease_extension).unwrap_or_else(|_| ChronoDuration::seconds(390))
    }

    fn current_interrupt_reason(&self) -> String {
        self.interrupt_reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "approval cancelled because turn was interrupted".to_string())
    }

    fn mark_interrupted_and_spawn_interrupt(&self, reason: &'static str) {
        if self.interrupt_flag.swap(true, Ordering::SeqCst) {
            return;
        }
        if let Ok(mut r) = self.interrupt_reason.lock()
            && r.is_none()
        {
            *r = Some(reason.to_string());
        }
        let matching_ctrl = {
            let map = self
                .engine
                .active_turns
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.get(&(self.org_id.clone(), self.room.id.clone()))
                .filter(|ctrl| ctrl.turn_id == self.turn_id)
                .cloned()
        };
        if let Some(ctrl) = matching_ctrl {
            ctrl.interrupt_flag.store(true, Ordering::SeqCst);
            if let Ok(mut r) = ctrl.interrupt_reason.lock()
                && r.is_none()
            {
                *r = Some(reason.to_string());
            }
        }
        let engine = self.engine.clone();
        let org_id = self.org_id.clone();
        let room_id = self.room.id.clone();
        let turn_id = self.turn_id.clone();
        tokio::spawn(async move {
            let _ = engine
                .interrupt_room_turn_if_active_turn_matches(&org_id, &room_id, &turn_id, reason)
                .await;
        });
    }

    async fn renew_active_worker_token(&self) {
        let token_id = self
            .token_id_slot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let Some(tid) = token_id else {
            return;
        };
        const RETRY_BACKOFFS_MS: [Option<u64>; 3] = [Some(50), Some(100), None];
        for (attempt, backoff_ms) in RETRY_BACKOFFS_MS.into_iter().enumerate() {
            match self
                .auth
                .extend_worker_token_expiry(&tid, EPHEMERAL_COMMS_MCP_TOKEN_TTL_SECS)
                .await
            {
                Ok(_) => return,
                Err(err) => {
                    tracing::warn!(
                        org_id = %self.org_id,
                        room_id = %self.room.id,
                        turn_id = %self.turn_id,
                        token_id = %tid,
                        attempt = attempt + 1,
                        error = ?err,
                        "failed to renew ephemeral comms worker token expiry"
                    );
                    let Some(delay_ms) = backoff_ms else {
                        return;
                    };
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
            }
        }
    }

    /// Performs the initial lease renewal before registering an approval wait.
    /// Returns `Ok(false)` when the turn is no longer `running` / lease was lost, and immediately
    /// triggers turn interruption scoped strictly to `self.turn_id` so the caller fails closed.
    async fn renew_initial_lease(&self) -> bool {
        let ext_chrono = self.lease_extension_chrono();
        match self
            .engine
            .renew_comms_turn_lease_with_retry(
                self.backend.as_ref(),
                &self.org_id,
                &self.room.id,
                &self.turn_id,
                ext_chrono,
            )
            .await
        {
            Ok(true) => {
                self.renew_active_worker_token().await;
                true
            }
            Ok(false) => {
                tracing::warn!(
                    org_id = %self.org_id,
                    room_id = %self.room.id,
                    turn_id = %self.turn_id,
                    "initial comms turn lease renewal returned false; interrupting turn"
                );
                self.mark_interrupted_and_spawn_interrupt("Turn lease lost before approval wait");
                false
            }
            Err(err) => {
                tracing::warn!(
                    org_id = %self.org_id,
                    room_id = %self.room.id,
                    turn_id = %self.turn_id,
                    error = ?err,
                    "failed to confirm initial comms turn lease after retries; failing closed"
                );
                self.mark_interrupted_and_spawn_interrupt(
                    "Unable to confirm turn lease before approval wait",
                );
                false
            }
        }
    }

    fn spawn_lease_and_reconcile_heartbeat(
        &self,
        inbox_card_id: Option<DecisionCardId>,
    ) -> oneshot::Sender<()> {
        let ext_chrono = self.lease_extension_chrono();
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
        let engine = self.engine.clone();
        let backend = Arc::clone(&self.backend);
        let auth = self.auth.clone();
        let token_id_slot = Arc::clone(&self.token_id_slot);
        let org_id = self.org_id.clone();
        let room_id = self.room.id.clone();
        let turn_id = self.turn_id.clone();
        let lease_interval = match self.approval_timeout {
            Some(t) => ROOM_APPROVAL_LEASE_HEARTBEAT_INTERVAL
                .min(t / 2)
                .max(Duration::from_millis(50)),
            None => ROOM_APPROVAL_LEASE_HEARTBEAT_INTERVAL,
        };
        let poll_interval = match self.approval_timeout {
            Some(t) => ROOM_APPROVAL_RECONCILE_POLL_INTERVAL
                .min(t / 4)
                .max(Duration::from_millis(25)),
            None => ROOM_APPROVAL_RECONCILE_POLL_INTERVAL,
        };

        tokio::spawn(async move {
            let mut lease_tick = tokio::time::interval(lease_interval);
            lease_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Skip immediate first tick since `renew_initial_lease` already ran.
            lease_tick.tick().await;

            let mut poll_tick = tokio::time::interval(poll_interval);
            poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            poll_tick.tick().await;

            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop_rx => break,
                    _ = lease_tick.tick() => {
                        let renew_res = tokio::select! {
                            biased;
                            _ = &mut stop_rx => break,
                            res = backend.renew_comms_turn_lease(
                                &org_id,
                                &room_id,
                                &turn_id,
                                ext_chrono,
                            ) => res,
                        };
                        if !matches!(stop_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)) {
                            break;
                        }
                        match renew_res {
                            Ok(true) => {
                                let token_id = token_id_slot
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .clone();
                                if let Some(tid) = token_id {
                                    let tok_res = tokio::select! {
                                        biased;
                                        _ = &mut stop_rx => break,
                                        res = auth.extend_worker_token_expiry(
                                            &tid,
                                            EPHEMERAL_COMMS_MCP_TOKEN_TTL_SECS,
                                        ) => res,
                                    };
                                    if let Err(err) = tok_res {
                                        tracing::warn!(
                                            org_id = %org_id,
                                            room_id = %room_id,
                                            turn_id = %turn_id,
                                            token_id = %tid,
                                            error = ?err,
                                            "failed to renew ephemeral comms worker token expiry on heartbeat"
                                        );
                                    }
                                }
                            }
                            Ok(false) => {
                                tracing::warn!(
                                    org_id = %org_id,
                                    room_id = %room_id,
                                    turn_id = %turn_id,
                                    "comms turn lease lost during approval wait; interrupting turn"
                                );
                                let _ = engine
                                    .interrupt_room_turn_if_active_turn_matches(
                                        &org_id,
                                        &room_id,
                                        &turn_id,
                                        "Turn lease lost while awaiting approval",
                                    )
                                    .await;
                                break;
                            }
                            Err(_) => {}
                        }
                    }
                    _ = poll_tick.tick(), if inbox_card_id.is_some() => {
                        let Some(ref card_id) = inbox_card_id else {
                            continue;
                        };
                        let card_res = tokio::select! {
                            biased;
                            _ = &mut stop_rx => break,
                            res = backend.get_decision_card_record(&org_id, card_id) => res,
                        };
                        if !matches!(stop_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)) {
                            break;
                        }
                        if let Ok(Some(record)) = card_res
                            && let Some((decision, approved, resolution_label, safe_reason)) =
                                extract_comms_approval_decision_from_card(&record)
                        {
                            let resume_lease =
                                ChronoDuration::from_std(engine.lease_duration())
                                    .unwrap_or_else(|_| ChronoDuration::seconds(360));
                            let renew_res = tokio::select! {
                                biased;
                                _ = &mut stop_rx => break,
                                res = engine.renew_comms_turn_lease_with_retry(
                                    backend.as_ref(),
                                    &org_id,
                                    &room_id,
                                    &turn_id,
                                    resume_lease,
                                ) => res,
                            };
                            if !matches!(stop_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)) {
                                break;
                            }
                            match renew_res {
                                Ok(true) => {}
                                Ok(false) => {
                                    let removed = {
                                        let mut map = engine
                                            .pending_inbox_approvals
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner());
                                        map.remove(&(org_id.clone(), card_id.clone()))
                                    };
                                    tracing::warn!(
                                        org_id = %org_id,
                                        room_id = %room_id,
                                        turn_id = %turn_id,
                                        card_id = %card_id,
                                        "comms turn lease lost during approval reconciliation; interrupting turn"
                                    );
                                    let _ = engine
                                        .interrupt_room_turn_if_active_turn_matches(
                                            &org_id,
                                            &room_id,
                                            &turn_id,
                                            "Turn lease lost while reconciling approval",
                                        )
                                        .await;
                                    if let Some(entry) = removed {
                                        let _ = entry.tx.send(ChatApprovalDecision::Rejected {
                                            decision_card_id: Some(card_id.clone()),
                                            resolution: "cancelled".to_string(),
                                            reason: Some(
                                                "comms turn is no longer active".to_string(),
                                            ),
                                        });
                                        engine
                                            .record_cancelled_approval_resolved_if_missing(
                                                backend.as_ref(),
                                                &org_id,
                                                &room_id,
                                                Some(turn_id.clone()),
                                                Some(entry.target_agent_id),
                                                card_id,
                                                "comms turn is no longer active",
                                                true,
                                            )
                                            .await;
                                    }
                                    break;
                                }
                                Err(err) => {
                                    let removed = {
                                        let mut map = engine
                                            .pending_inbox_approvals
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner());
                                        map.remove(&(org_id.clone(), card_id.clone()))
                                    };
                                    if let Some(entry) = removed {
                                        tracing::warn!(
                                            org_id = %org_id,
                                            room_id = %room_id,
                                            turn_id = %turn_id,
                                            card_id = %card_id,
                                            error = ?err,
                                            "failed to confirm comms turn lease after retries during approval reconciliation; failing closed"
                                        );
                                        let _ = engine
                                            .interrupt_room_turn_if_active_turn_matches(
                                                &org_id,
                                                &room_id,
                                                &turn_id,
                                                "Unable to confirm turn lease while reconciling approval",
                                            )
                                            .await;
                                        let _ = entry.tx.send(ChatApprovalDecision::Rejected {
                                            decision_card_id: Some(card_id.clone()),
                                            resolution: "cancelled".to_string(),
                                            reason: Some(
                                                "unable to confirm comms turn lease".to_string(),
                                            ),
                                        });
                                        engine
                                            .record_cancelled_approval_resolved_if_missing(
                                                backend.as_ref(),
                                                &org_id,
                                                &room_id,
                                                Some(turn_id.clone()),
                                                Some(entry.target_agent_id),
                                                card_id,
                                                "unable to confirm comms turn lease",
                                                true,
                                            )
                                            .await;
                                    }
                                    break;
                                }
                            }
                            if let Some((r_id, t_id, agent_id, sent)) = engine
                                .deliver_pending_room_approval_decision(&org_id, card_id, decision)
                                && sent
                            {
                                engine
                                    .record_approval_resolved_with_retry(
                                        backend.as_ref(),
                                        &org_id,
                                        &r_id,
                                        Some(t_id),
                                        Some(agent_id),
                                        card_id,
                                        approved,
                                        &resolution_label,
                                        safe_reason,
                                        true,
                                        false,
                                    )
                                    .await;
                            }
                            break;
                        }
                    }
                }
            }
        });
        stop_tx
    }

    async fn emit_blocked_approval(&self, reason: &str) {
        let _ = self
            .engine
            .record_and_publish_event(
                self.backend.as_ref(),
                &self.org_id,
                &self.room.id,
                Some(self.turn_id.clone()),
                "approval_resolved",
                json!({
                    "turn_id": self.turn_id,
                    "target_agent_id": self.target_agent_id,
                    "decision_card_id": Value::Null,
                    "approved": false,
                    "resolution": "blocked_requires_owner_approval",
                    "reason": reason,
                }),
            )
            .await;
    }
}

#[async_trait::async_trait]
impl ChatApprovalBridge for CommsRoomApprovalBridge {
    async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
        const BLOCKED_REASON: &str = "Owner approval is required before performing this action; escalate to the owner with escalate_to_owner if you need sign-off.";

        if self.interrupt_flag.load(Ordering::SeqCst) {
            return None;
        }

        let (redacted_summary, _) = self.ai_service.redact_text(&req.summary);
        let safe_summary = truncate_utf8(redacted_summary.replace('\0', "").trim(), 512);
        let safe_repo = req.repository.map(|r| {
            let (redacted, _) = self.ai_service.redact_text(&r);
            truncate_utf8(redacted.replace('\0', "").trim(), 140)
        });

        let prepared = prepare_comms_approval_card(
            self.backend.as_ref(),
            &self.org_id,
            &self.room,
            &self.turn_id,
            &self.target_agent_id,
            req.action,
            &safe_summary,
            safe_repo.as_deref(),
        )
        .await;

        if self.interrupt_flag.load(Ordering::SeqCst) {
            return None;
        }

        let Some((card_id, card, inbox_metadata)) = prepared else {
            // Fail closed when the room explicitly targets a missing/archived product, or when
            // the requested action is privileged, deploys to an environment, or requires exact-plan
            // SHA approval without valid product/environment policy context.
            if self.room.product_id.is_some()
                || self.room.project_id.is_some()
                || self.room.ticket_id.is_some()
                || req.action.is_privileged()
                || req.action.requires_exact_plan_approval()
                || req.action.requires_environment()
            {
                self.emit_blocked_approval(BLOCKED_REASON).await;
                return None;
            }

            // Org has no active product and the action is non-privileged: create a room-scoped
            // live approval resolvable inline via `/api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve`.
            let Ok(raw_card_id) = generate_hex_id("card_") else {
                self.emit_blocked_approval(BLOCKED_REASON).await;
                return None;
            };
            let Ok(card_id) = DecisionCardId::new(raw_card_id) else {
                self.emit_blocked_approval(BLOCKED_REASON).await;
                return None;
            };

            if !self.renew_initial_lease().await {
                return None;
            }
            let heartbeat_stop = self.spawn_lease_and_reconcile_heartbeat(None);
            let (tx, rx) = oneshot::channel::<ChatApprovalDecision>();
            let key = (self.org_id.clone(), self.room.id.clone(), card_id.clone());
            {
                let mut map = self
                    .engine
                    .pending_room_approvals
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                map.insert(
                    key.clone(),
                    PendingRoomApprovalEntry {
                        turn_id: self.turn_id.clone(),
                        target_agent_id: self.target_agent_id.clone(),
                        created_at: std::time::Instant::now(),
                        waiter_claimed_by_owner: false,
                        dropped: false,
                        state: RoomApprovalState::Pending { tx },
                    },
                );
                prune_terminal_room_approvals(&mut map);
            }
            let map_ref = Arc::clone(&self.engine.pending_room_approvals);
            let stop_slot = StdMutex::new(Some(heartbeat_stop));
            let pending = PendingChatApproval::new(card_id.clone(), rx, move || {
                if let Some(stop_tx) = stop_slot.lock().unwrap_or_else(|e| e.into_inner()).take() {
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
                if matches!(entry.state, RoomApprovalState::Pending { .. }) {
                    entry.state = RoomApprovalState::Cancelled;
                }
                !entry.waiter_claimed_by_owner
                    && !matches!(entry.state, RoomApprovalState::Resolving { .. })
            });

            // Race guard right after inserting into `pending_room_approvals`.
            if self.interrupt_flag.load(Ordering::SeqCst) {
                let reason = self.current_interrupt_reason();
                let _ = self.cancel_approval(&card_id, "cancelled", &reason).await;
                drop(pending);
                return None;
            }

            if self
                .engine
                .record_and_publish_event(
                    self.backend.as_ref(),
                    &self.org_id,
                    &self.room.id,
                    Some(self.turn_id.clone()),
                    "approval_requested",
                    json!({
                        "turn_id": self.turn_id,
                        "target_agent_id": self.target_agent_id,
                        "decision_card_id": card_id,
                        "action": req.action,
                        "summary": safe_summary,
                        "repository": safe_repo,
                        "backed_by_inbox": false,
                    }),
                )
                .await
                .is_err()
            {
                drop(pending);
                self.emit_blocked_approval(BLOCKED_REASON).await;
                return None;
            }

            if self.interrupt_flag.load(Ordering::SeqCst) {
                let reason = self.current_interrupt_reason();
                let _ = self.cancel_approval(&card_id, "cancelled", &reason).await;
                drop(pending);
                return None;
            }

            return Some(pending);
        };

        // Verify and extend turn lease BEFORE creating the Decision Inbox card.
        if !self.renew_initial_lease().await {
            return None;
        }

        // Register the pending waiter BEFORE persisting the Decision Inbox card so a concurrent
        // owner resolution via `/api/v1/inbox/{card_id}/resolve` or inline `/comms` can never
        // race ahead of registration.
        let (tx, rx) = oneshot::channel::<ChatApprovalDecision>();
        let key = (self.org_id.clone(), card_id.clone());
        {
            let mut map = self
                .engine
                .pending_inbox_approvals
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.insert(
                key.clone(),
                PendingInboxApprovalEntry {
                    room_id: self.room.id.clone(),
                    turn_id: self.turn_id.clone(),
                    target_agent_id: self.target_agent_id.clone(),
                    tx,
                },
            );
        }
        let card_persisted = Arc::new(AtomicBool::new(false));
        let card_persisted_drop = Arc::clone(&card_persisted);
        let map_ref = Arc::clone(&self.engine.pending_inbox_approvals);
        let stop_slot: Arc<StdMutex<Option<oneshot::Sender<()>>>> = Arc::new(StdMutex::new(None));
        let stop_slot_drop = Arc::clone(&stop_slot);
        let engine_drop = self.engine.clone();
        let backend_drop = Arc::clone(&self.backend);
        let ai_drop = self.ai_service.clone();
        let org_id_drop = self.org_id.clone();
        let room_id_drop = self.room.id.clone();
        let turn_id_drop = self.turn_id.clone();
        let agent_id_drop = self.target_agent_id.clone();
        let card_id_drop = card_id.clone();
        let pending = PendingChatApproval::new(card_id.clone(), rx, move || {
            if let Some(stop_tx) = stop_slot_drop
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
            {
                let _ = stop_tx.send(());
            }
            let was_unclaimed = {
                let mut map = map_ref.lock().unwrap_or_else(|e| e.into_inner());
                map.remove(&key).is_some()
            };
            // Ensure an early drop (e.g. turn future cancellation/panic) NEVER orphans a persisted
            // `Pending` Decision Inbox card in storage, and if the card was already resolved
            // externally before delivery (`AlreadyResolved`), still emit a terminal `cancelled`
            // event so the room stream never stalls.
            if was_unclaimed
                && card_persisted_drop.load(Ordering::SeqCst)
                && let Ok(handle) = tokio::runtime::Handle::try_current()
            {
                handle.spawn(async move {
                    let outcome = engine_drop
                        .cancel_single_comms_approval(
                            backend_drop.as_ref(),
                            &ai_drop,
                            &org_id_drop,
                            &room_id_drop,
                            Some(&turn_id_drop),
                            Some(&agent_id_drop),
                            &card_id_drop,
                            "cancelled",
                            "approval cancelled because turn ended",
                        )
                        .await;
                    if outcome == CancelApprovalOutcome::AlreadyResolved {
                        engine_drop
                            .record_cancelled_approval_resolved_if_missing(
                                backend_drop.as_ref(),
                                &org_id_drop,
                                &room_id_drop,
                                Some(turn_id_drop),
                                Some(agent_id_drop),
                                &card_id_drop,
                                "approval wait ended before decision delivery",
                                true,
                            )
                            .await;
                    }
                });
            }
            was_unclaimed
        });

        // Race guard right after registering the waiter (before persisting the Inbox card).
        if self.interrupt_flag.load(Ordering::SeqCst) {
            drop(pending);
            return None;
        }

        if self
            .backend
            .create_decision_card_with_metadata(&card, &inbox_metadata)
            .await
            .is_err()
        {
            drop(pending);
            self.emit_blocked_approval(BLOCKED_REASON).await;
            return None;
        }
        card_persisted.store(true, Ordering::SeqCst);

        // Race guard right after persisting the Inbox card: if pause/close raced with card
        // creation, cancel the persisted card immediately and emit `approval_resolved`.
        if self.interrupt_flag.load(Ordering::SeqCst) {
            let reason = self.current_interrupt_reason();
            let _ = self.cancel_approval(&card_id, "cancelled", &reason).await;
            drop(pending);
            return None;
        }

        let _ = self
            .engine
            .record_and_publish_event(
                self.backend.as_ref(),
                &self.org_id,
                &self.room.id,
                Some(self.turn_id.clone()),
                "approval_requested",
                json!({
                    "turn_id": self.turn_id,
                    "target_agent_id": self.target_agent_id,
                    "decision_card_id": card_id,
                    "action": req.action,
                    "summary": safe_summary,
                    "repository": safe_repo,
                    "backed_by_inbox": true,
                }),
            )
            .await;

        if self.interrupt_flag.load(Ordering::SeqCst) {
            let reason = self.current_interrupt_reason();
            let _ = self.cancel_approval(&card_id, "cancelled", &reason).await;
            drop(pending);
            return None;
        }

        let heartbeat_stop = self.spawn_lease_and_reconcile_heartbeat(Some(card_id));
        *stop_slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(heartbeat_stop);

        Some(pending)
    }

    async fn cancel_approval(
        &self,
        decision_card_id: &DecisionCardId,
        resolution: &str,
        reason: &str,
    ) -> CancelApprovalOutcome {
        self.engine
            .cancel_single_comms_approval(
                self.backend.as_ref(),
                &self.ai_service,
                &self.org_id,
                &self.room.id,
                Some(&self.turn_id),
                Some(&self.target_agent_id),
                decision_card_id,
                resolution,
                reason,
            )
            .await
    }

    async fn on_approval_wait_finished(&self) -> bool {
        if self.interrupt_flag.load(Ordering::SeqCst) {
            return false;
        }
        let lease_chrono = ChronoDuration::from_std(self.engine.lease_duration())
            .unwrap_or_else(|_| ChronoDuration::seconds(360));
        match self
            .engine
            .renew_comms_turn_lease_with_retry(
                self.backend.as_ref(),
                &self.org_id,
                &self.room.id,
                &self.turn_id,
                lease_chrono,
            )
            .await
        {
            Ok(true) => {
                if self.interrupt_flag.load(Ordering::SeqCst) {
                    return false;
                }
                self.renew_active_worker_token().await;
                !self.interrupt_flag.load(Ordering::SeqCst)
            }
            Ok(false) => {
                tracing::warn!(
                    org_id = %self.org_id,
                    room_id = %self.room.id,
                    turn_id = %self.turn_id,
                    "comms turn lease lost upon approval wait completion; interrupting turn"
                );
                // Mark locally interrupted immediately and spawn remote/turn teardown
                // asynchronously so callers on remote tunnel approval tasks never deadlock
                // awaiting `TurnInterrupt` before sending `TurnApprovalResponse` /
                // `TurnApprovalCancelAck`.
                self.mark_interrupted_and_spawn_interrupt(
                    "Turn lease lost when resuming after approval",
                );
                false
            }
            Err(err) => {
                tracing::warn!(
                    org_id = %self.org_id,
                    room_id = %self.room.id,
                    turn_id = %self.turn_id,
                    error = ?err,
                    "failed to confirm comms turn lease after retries upon approval wait completion; failing closed"
                );
                self.mark_interrupted_and_spawn_interrupt(
                    "Unable to confirm turn lease when resuming after approval",
                );
                false
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn prepare_comms_approval_card(
    backend: &dyn OwnerBackend,
    org_id: &OrgId,
    room: &CommsRoomRecord,
    turn_id: &RoomTurnId,
    target_agent_id: &AgentId,
    action: ActionType,
    summary: &str,
    repository: Option<&str>,
) -> Option<(DecisionCardId, DecisionCard, Value)> {
    // Never downgrade exact-plan infrastructure actions: fail closed.
    if action.requires_exact_plan_approval() {
        return None;
    }

    let products = backend.list_products_for_org(org_id).await.ok()?;
    let is_active_product = |pid: &ProductId| {
        products
            .iter()
            .any(|p| p.product.id() == pid && !p.product.status().is_archived())
    };
    let project_rec = match room.project_id.as_ref() {
        Some(pid) => backend.get_project(org_id, pid).await.ok()?,
        None => None,
    };
    let ticket_rec = match room.ticket_id.as_ref() {
        Some(tid) => backend.get_ticket(org_id, tid).await.ok()?,
        None => None,
    };

    let target_product_id: ProductId = match room.product_id.as_ref() {
        Some(pid) => {
            if !is_active_product(pid) {
                return None;
            }
            pid.clone()
        }
        None => {
            // Never guess a product for privileged or environment-scoped actions.
            if action.is_privileged() || action.requires_environment() {
                return None;
            }
            ticket_rec
                .as_ref()
                .map(|t| &t.product_id)
                .filter(|pid| is_active_product(pid))
                .cloned()
                .or_else(|| {
                    project_rec
                        .as_ref()
                        .map(|p| &p.product_id)
                        .filter(|pid| is_active_product(pid))
                        .cloned()
                })?
        }
    };

    let target_environment = if action.requires_environment() {
        let required_tier = match action {
            ActionType::DeployStaging => EnvironmentTier::Staging,
            ActionType::DeployProduction => EnvironmentTier::Production,
            _ => return None,
        };
        let policy = backend
            .get_product_policy(org_id, &target_product_id)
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

    let repo_id = repository.and_then(|r| RepoIdentifier::parse(r).ok());
    if action.requires_repository()
        && repo_id.is_none()
        && (action.is_privileged() || action.requires_environment())
    {
        return None;
    }

    let card_id = DecisionCardId::new(generate_hex_id("card_").ok()?).ok()?;
    let clean_summary = if summary.trim().is_empty() {
        "Agent requested approval to perform a guarded room action.".to_string()
    } else {
        summary.trim().to_string()
    };

    let card_kind = if action.requires_repository() && repo_id.is_none() {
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

    let mut card_project_id = project_rec
        .as_ref()
        .filter(|p| p.product_id == target_product_id)
        .map(|p| p.id.clone());
    let matched_ticket = ticket_rec.as_ref().filter(|t| {
        t.product_id == target_product_id
            && card_project_id
                .as_ref()
                .is_none_or(|pid| &t.project_id == pid)
    });
    if card_project_id.is_none()
        && let Some(ticket) = matched_ticket
    {
        card_project_id = Some(ticket.project_id.clone());
    }

    let card_title = format!("Room Approval Request: {}", room.title)
        .chars()
        .take(160)
        .collect::<String>();
    // Decouple mid-turn room tool approvals from linked ticket workflow by passing
    // `ticket_id: None`: approving, rejecting, cancelling, or timing out a room tool approval
    // must NEVER unblock a blocked ticket or place a rejection hold on a linked ticket.
    let card = DecisionCard::new(
        card_id.clone(),
        org_id.clone(),
        target_product_id,
        card_title,
        card_kind,
    )
    .ok()?
    .with_context(card_project_id, None, Some(target_agent_id.clone()))
    .ok()?;

    let inbox_metadata = json!({
        "source": "agent_comms_room",
        "comms_approval": true,
        "comms_room_id": room.id,
        "comms_room_title": room.title,
        "comms_room_url": format!("/comms?room={}", room.id.as_str()),
        "comms_turn_id": turn_id,
        "comms_agent_id": target_agent_id,
        "action": action,
        "live_pause": true,
        "why_you": "The agent requested owner approval under room autonomy guardrails before proceeding with a guarded action.",
        "recommendation": "Review the requested action and approve or reject it in the Decision Inbox or inline in Agent Comms.",
        "impact": clean_summary,
        "after_your_answer": format!("Resolving this card delivers your approval decision directly to the paused turn in /comms?room={}", room.id.as_str()),
        "options": ["Approve action", "Reject action"],
        "option_outcomes": {
            "Approve action": "approve",
            "Reject action": "reject"
        }
    });

    Some((card_id, card, inbox_metadata))
}

fn build_room_turn_prompt(
    ai_service: &WorkspaceAiService,
    room: &CommsRoomRecord,
    target_agent: &Agent,
    participants: &[CommsParticipantRecord],
    agents: &[Agent],
    teams: &[Team],
    messages: &[CommsMessageRecord],
) -> (String, String, Vec<(String, String)>) {
    let team_by_id: HashMap<&TeamId, &Team> = teams.iter().map(|t| (t.id(), t)).collect();
    let agent_by_id: HashMap<&AgentId, &Agent> = agents.iter().map(|a| (a.id(), a)).collect();

    let mut ctx = Vec::new();
    ctx.push(format!(
        "MULTI-AGENT ROOM: '{}' (room_id={}, kind={}, turn={}/{})",
        room.title,
        room.id,
        room.kind.as_str(),
        room.turn_count,
        room.turn_limit
    ));
    if !room.topic.is_empty() {
        let (safe_topic, _) = ai_service.redact_text(&room.topic);
        ctx.push(format!("Room Topic: {safe_topic}"));
    }
    ctx.push(format!(
        "You are: {} (agent_id={}, role='{}')",
        target_agent.name(),
        target_agent.id(),
        target_agent.role()
    ));

    ctx.push("Room Participants:".to_string());
    for p in participants {
        if let Some(a) = agent_by_id.get(&p.agent_id) {
            let team_label = team_by_id
                .get(a.team_id())
                .map(|t| {
                    if t.lead_agent_id() == Some(a.id()) {
                        format!("{} [Team Lead]", t.name())
                    } else {
                        t.name().to_string()
                    }
                })
                .unwrap_or_else(|| a.team_id().as_str().to_string());
            ctx.push(format!(
                "- {} (agent_id={}, role='{}', team='{}')",
                a.name(),
                a.id(),
                a.role(),
                team_label
            ));
        }
    }

    ctx.push(format!(
        "ROOM RULES (STRICT): \
         1. Agent-to-agent rooms run under approval-gated autonomy (`ApprovalRequired`). \
         Safe read-only inspection (reading files and running safe read-only commands such as `ls`, `cat`, `rg`, `git status`, `git log`, `git diff`) is permitted to gather context. \
         File writes, mutating commands, git pushes, and external PM/Linear/deploy actions require explicit owner approval—Dispatch will request owner approval or block and instruct you to escalate via `escalate_to_owner`. \
         Always post your reply using `post_room_message` (using the 5 Dispatch room MCP tools for room coordination). \
         2. When replying to another agent who asked you a question, proposed a design, or opened a discussion with you, ALWAYS include their `agent_id` in `mentioned_agent_ids` (and address them with `@Name`) when calling `post_room_message` so they receive your response and can confirm alignment, follow up, or close the loop (at most {MAX_COMMS_MENTIONS_PER_MESSAGE} participants per message). \
         Only omit `mentioned_agent_ids` when you are explicitly closing out an already-agreed final conclusion with no further agent input needed, or when answering a direct one-off question from the human Owner (the Owner does not need an agent `@mention`). \
         Keep your posted room message clean and direct—do not include narration of tool lookups in the posted room message. \
         3. If blocked on a human decision, call `escalate_to_owner` with a clear reason and question. \
         4. If you are a Team Lead or Executive and need a specialist from your own team or reporting subtree, you may call `invite_to_room`."
    ));

    let recent: Vec<&CommsMessageRecord> = messages
        .iter()
        .rev()
        .take(MAX_ROOM_HISTORY_MESSAGES)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();

    let mut history = Vec::with_capacity(recent.len());
    let mut transcript_lines = Vec::with_capacity(recent.len());
    for m in &recent {
        let sender_label = match m.sender_kind {
            CommsMessageSenderKind::Owner => "Owner".to_string(),
            CommsMessageSenderKind::System => "System".to_string(),
            CommsMessageSenderKind::Agent => m
                .sender_agent_id
                .as_ref()
                .and_then(|aid| agent_by_id.get(aid))
                .map(|a| format!("{} ({})", a.name(), a.id()))
                .or_else(|| m.sender_agent_id.as_ref().map(|id| id.as_str().to_string()))
                .unwrap_or_else(|| "Agent".to_string()),
        };
        let (safe_body, _) = ai_service.redact_text(&m.content);
        let bounded = truncate_utf8(&safe_body, MAX_ROOM_HISTORY_MSG_BYTES);
        let mentions_suffix = if m.mentioned_agent_ids.is_empty() {
            String::new()
        } else {
            let list: Vec<&str> = m.mentioned_agent_ids.iter().map(AgentId::as_str).collect();
            format!(" [mentions: {}]", list.join(", "))
        };
        transcript_lines.push(format!(
            "[#{}] {}{}: {}",
            m.seq, sender_label, mentions_suffix, bounded
        ));
        history.push((sender_label, bounded));
    }

    let prompt = format!(
        "You were @mentioned in multi-agent room '{}' (room_id={}).\n\nRecent transcript:\n{}\n\n\
         Respond concisely and directly to the latest message using `post_room_message` (without narrating tool lookups). \
         When replying to another agent who asked a question, proposed a design, or opened a discussion, include their `agent_id` in `mentioned_agent_ids` and address them with `@Name` so they receive your response and can confirm or follow up; \
         omit `mentioned_agent_ids` only when closing out an already-agreed final conclusion or answering a direct one-off question from the Owner.",
        room.title,
        room.id,
        transcript_lines.join("\n")
    );

    (ctx.join("\n"), prompt, history)
}

fn build_comms_turn_inputs(
    org_id: &OrgId,
    room_id: &RoomId,
    msg_id: &RoomMessageId,
    mentions: &[AgentId],
) -> Result<Vec<EnqueueCommsTurnInput>, OwnerError> {
    let mut turn_inputs = Vec::with_capacity(mentions.len());
    for target_id in mentions {
        let tid = RoomTurnId::new(generate_hex_id("rturn_")?).map_err(|_| OwnerError::Internal)?;
        turn_inputs.push(EnqueueCommsTurnInput {
            id: tid,
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            target_agent_id: target_id.clone(),
            triggered_by_message_id: msg_id.clone(),
        });
    }
    Ok(turn_inputs)
}

fn is_valid_mention_prefix(prefix: &str) -> bool {
    let mut rev = prefix.chars().rev();
    let Some(prev) = rev.next() else {
        return true;
    };
    if prev.is_whitespace() {
        return true;
    }
    if prev == '_' {
        // Allow Markdown emphasis openers (`_@Name_`, `__@Name__`), while rejecting
        // identifier/email prefixes like `user_@example.com`.
        return match rev.find(|&c| c != '_') {
            None => true,
            Some(before) => !before.is_alphanumeric(),
        };
    }
    matches!(prev, '(' | '[' | '{' | '"' | '\'' | '*' | ',' | ';' | ':')
}

fn strip_prefix_case_insensitive<'a>(haystack: &'a str, needle: &str) -> Option<&'a str> {
    let mut h_chars = haystack.char_indices().peekable();
    for nc in needle.chars() {
        let (_, hc) = h_chars.next()?;
        if !nc.to_lowercase().eq(hc.to_lowercase()) {
            return None;
        }
    }
    let next_byte = h_chars
        .peek()
        .map(|(idx, _)| *idx)
        .unwrap_or(haystack.len());
    Some(&haystack[next_byte..])
}

/// Extracts mentioned active participant `AgentId`s from a fallback plain-text agent reply
/// (when the harness replied directly in text rather than calling `post_room_message`).
///
/// Supports both qualified `@Name (agent_id)` and bare `@Name` mentions (longest name first,
/// case-insensitive), ignores email addresses and sender self-mentions, skips ambiguous bare
/// names shared by multiple active participants, deduplicates in first-appearance order, and
/// caps the result at [`dispatch_core::MAX_COMMS_MENTIONS_PER_MESSAGE`].
fn extract_fallback_mentioned_agent_ids(
    content: &str,
    sender_agent_id: &AgentId,
    participants: &[CommsParticipantRecord],
    agents: &[Agent],
) -> Vec<AgentId> {
    if content.is_empty() || !content.contains('@') {
        return Vec::new();
    }

    let participant_ids: HashSet<&AgentId> = participants.iter().map(|p| &p.agent_id).collect();
    let all_agent_ids: HashSet<&str> = agents.iter().map(|a| a.id().as_str()).collect();

    struct NameGroup<'a> {
        lower_name: String,
        sample_name: &'a str,
        char_len: usize,
        byte_len: usize,
        eligible_agent_ids: Vec<&'a AgentId>,
        has_excluded_agent: bool,
    }

    // Populate display names from ALL org agents so longer excluded names (sender, paused,
    // inactive, or non-participant) shadow shorter active participant prefixes, while tracking
    // eligible active non-sender room participants separately.
    let mut groups_map: HashMap<String, NameGroup<'_>> = HashMap::new();
    let mut has_any_eligible = false;
    for agent in agents {
        let trimmed_name = agent.name().trim();
        if trimmed_name.is_empty() {
            continue;
        }
        let is_eligible = agent.id() != sender_agent_id
            && agent.status() == AgentStatus::Active
            && participant_ids.contains(agent.id());
        let lower_name = trimmed_name.to_lowercase();
        let entry = groups_map
            .entry(lower_name.clone())
            .or_insert_with(|| NameGroup {
                lower_name,
                sample_name: trimmed_name,
                char_len: trimmed_name.chars().count(),
                byte_len: trimmed_name.len(),
                eligible_agent_ids: Vec::new(),
                has_excluded_agent: false,
            });
        if is_eligible {
            has_any_eligible = true;
            if !entry.eligible_agent_ids.contains(&agent.id()) {
                entry.eligible_agent_ids.push(agent.id());
            }
        } else {
            entry.has_excluded_agent = true;
        }
    }

    if !has_any_eligible {
        return Vec::new();
    }

    let mut groups: Vec<NameGroup<'_>> = groups_map.into_values().collect();
    groups.sort_by(|a, b| {
        b.char_len
            .cmp(&a.char_len)
            .then_with(|| b.byte_len.cmp(&a.byte_len))
            .then_with(|| a.lower_name.cmp(&b.lower_name))
    });

    let mut mentions: Vec<AgentId> = Vec::new();
    let mut next_allowed_byte: usize = 0;

    for (at_idx, ch) in content.char_indices() {
        if at_idx < next_allowed_byte || ch != '@' {
            continue;
        }
        if !is_valid_mention_prefix(&content[..at_idx]) {
            continue;
        }
        let preceded_by_emphasis_underscore = content[..at_idx].ends_with('_');

        let rest = &content[at_idx + 1..];
        for group in &groups {
            let Some(after_name) = strip_prefix_case_insensitive(rest, group.sample_name) else {
                continue;
            };
            let name_matched_bytes = rest.len() - after_name.len();

            // 1. Check qualified `@Name (agent_id)` first so disambiguated mentions succeed even
            //    when multiple agents share the same display name.
            let trimmed_space = after_name.trim_start_matches([' ', '\t']);
            let mut mismatched_qualified_consumed: Option<usize> = None;
            if let Some(inside) = trimmed_space.strip_prefix('(')
                && let Some(close_idx) = inside.find(')')
            {
                let raw_id = inside[..close_idx].trim();
                let consumed_after_name =
                    (after_name.len() - trimmed_space.len()) + 1 + close_idx + 1;
                if let Some(&matched_id) = group
                    .eligible_agent_ids
                    .iter()
                    .find(|aid| aid.as_str() == raw_id)
                {
                    if !mentions.iter().any(|existing| existing == matched_id) {
                        mentions.push(matched_id.clone());
                    }
                    next_allowed_byte = at_idx + 1 + name_matched_bytes + consumed_after_name;
                    break;
                }
                if all_agent_ids.contains(raw_id) {
                    mismatched_qualified_consumed = Some(consumed_after_name);
                }
            }
            if let Some(consumed_after_name) = mismatched_qualified_consumed {
                next_allowed_byte = at_idx + 1 + name_matched_bytes + consumed_after_name;
                break;
            }

            // 2. Otherwise check bare `@Name` with a non-alphanumeric/non-underscore boundary
            //    (allowing closing Markdown `_`/`__` when the mention opened with `_`).
            let valid_boundary = match after_name.chars().next() {
                None => true,
                Some('_') if preceded_by_emphasis_underscore => after_name
                    .trim_start_matches('_')
                    .chars()
                    .next()
                    .is_none_or(|c| !c.is_alphanumeric()),
                Some(c) => !c.is_alphanumeric() && c != '_',
            };
            if !valid_boundary {
                continue;
            }
            if group.eligible_agent_ids.len() == 1 && !group.has_excluded_agent {
                let matched_id = group.eligible_agent_ids[0];
                if !mentions.iter().any(|existing| existing == matched_id) {
                    mentions.push(matched_id.clone());
                }
            }
            next_allowed_byte = at_idx + 1 + name_matched_bytes;
            break;
        }

        if mentions.len() >= dispatch_core::MAX_COMMS_MENTIONS_PER_MESSAGE {
            break;
        }
    }

    mentions
}

pub(crate) async fn load_org_roster_snapshot(
    backend: &dyn OwnerBackend,
    org_id: &OrgId,
) -> Result<(OrgRoster, Vec<Team>, Vec<Agent>), OwnerError> {
    let org = backend
        .get_organization(org_id)
        .await?
        .ok_or(OwnerError::NotFound("organization not found"))?;
    let teams = backend.list_teams_for_org(org_id).await?;
    let agents = backend.list_agents_for_org(org_id).await?;
    let roster = build_org_roster_from_parts(&org, &teams, &agents)?;
    Ok((roster, teams, agents))
}

pub(crate) fn build_org_roster_from_parts(
    org: &Organization,
    teams: &[Team],
    agents: &[Agent],
) -> Result<OrgRoster, OwnerError> {
    let mut roster = OrgRoster::new();
    roster
        .register_organization(org.clone())
        .map_err(|_| OwnerError::Internal)?;

    let mut pending_leads = Vec::new();
    for team in teams {
        let base = Team::new(
            team.id().clone(),
            team.org_id().clone(),
            team.name(),
            team.key(),
        )
        .map_err(|_| OwnerError::Internal)?;
        roster
            .register_team(base)
            .map_err(|_| OwnerError::Internal)?;
        if let Some(lead) = team.lead_agent_id() {
            pending_leads.push((team.id().clone(), lead.clone()));
        }
    }

    let mut pending_managers = Vec::new();
    for agent in agents {
        let base = match agent.host_id() {
            Some(h) => Agent::new_with_host(
                agent.id().clone(),
                agent.org_id().clone(),
                agent.team_id().clone(),
                agent.name(),
                agent.role(),
                agent.runtime(),
                h.clone(),
            ),
            None => Agent::new(
                agent.id().clone(),
                agent.org_id().clone(),
                agent.team_id().clone(),
                agent.name(),
                agent.role(),
                agent.runtime(),
            ),
        }
        .map_err(|_| OwnerError::Internal)?
        .with_credentials(agent.credential_grants().iter().cloned())
        .with_permissions(agent.execution_permissions().iter().copied())
        .with_status(agent.status())
        .with_chat_autonomy_mode(agent.chat_autonomy_mode());
        roster
            .register_agent(base)
            .map_err(|_| OwnerError::Internal)?;
        if let Some(mgr) = agent.reports_to() {
            pending_managers.push((agent.id().clone(), mgr.clone()));
        }
    }
    for (aid, mgr) in pending_managers {
        roster
            .set_manager(&aid, Some(mgr))
            .map_err(|_| OwnerError::Internal)?;
    }
    for (tid, lead) in pending_leads {
        roster
            .set_team_lead_hydrated(&tid, Some(lead))
            .map_err(|_| OwnerError::Internal)?;
    }
    Ok(roster)
}

#[allow(clippy::too_many_arguments)]
fn assemble_room_summary(
    room: &CommsRoomRecord,
    participants: &[CommsParticipantRecord],
    agents: &[Agent],
    teams: &[Team],
    latest_message: Option<&CommsMessageRecord>,
    message_count: u64,
    active_turn_count: u64,
    pending_question_count: u32,
    pending_approval_count: u32,
) -> CommsRoomSummary {
    let agent_by_id: HashMap<&AgentId, &Agent> = agents.iter().map(|a| (a.id(), a)).collect();
    let team_by_id: HashMap<&TeamId, &Team> = teams.iter().map(|t| (t.id(), t)).collect();

    let participant_summaries = participants
        .iter()
        .filter_map(|p| {
            let a = agent_by_id.get(&p.agent_id)?;
            let team = team_by_id.get(a.team_id());
            let team_name = team
                .map(|t| t.name().to_string())
                .unwrap_or_else(|| a.team_id().as_str().to_string());
            let is_team_lead = team.is_some_and(|t| t.lead_agent_id() == Some(a.id()));
            Some(CommsParticipantSummary {
                agent_id: a.id().clone(),
                agent_name: a.name().to_string(),
                agent_role: a.role().to_string(),
                team_id: a.team_id().clone(),
                team_name,
                is_team_lead,
                status: a.status().into(),
            })
        })
        .collect();

    let (latest_preview, latest_sender, latest_at) = match latest_message {
        Some(m) => {
            let sender = match m.sender_kind {
                CommsMessageSenderKind::Owner => Some("Owner".to_string()),
                CommsMessageSenderKind::System => Some("System".to_string()),
                CommsMessageSenderKind::Agent => m
                    .sender_agent_id
                    .as_ref()
                    .and_then(|aid| agent_by_id.get(aid))
                    .map(|a| a.name().to_string())
                    .or_else(|| m.sender_agent_id.as_ref().map(|id| id.as_str().to_string())),
            };
            (
                format_chat_message_preview(&m.content),
                sender,
                Some(m.created_at),
            )
        }
        None => (None, None, None),
    };

    CommsRoomSummary {
        id: room.id.clone(),
        org_id: room.org_id.clone(),
        title: room.title.clone(),
        topic: room.topic.clone(),
        kind: room.kind,
        status: room.status,
        pause_reason: room.pause_reason.clone(),
        created_by_agent_id: room.created_by_agent_id.clone(),
        created_by_owner: room.created_by_owner,
        parent_chat_session_id: room.parent_chat_session_id.clone(),
        product_id: room.product_id.clone(),
        project_id: room.project_id.clone(),
        ticket_id: room.ticket_id.clone(),
        turn_count: room.turn_count,
        turn_limit: room.turn_limit,
        escalation_card_id: room.escalation_card_id.clone(),
        participants: participant_summaries,
        latest_message_preview: latest_preview,
        latest_message_sender: latest_sender,
        latest_message_at: latest_at,
        message_count,
        active_turn_count,
        pending_question_count,
        pending_approval_count,
        created_at: room.created_at,
        updated_at: room.updated_at,
        closed_at: room.closed_at,
    }
}

async fn build_comms_room_closed_chat_bridge_prompt(
    backend: &dyn OwnerBackend,
    org_id: &OrgId,
    room_id: &RoomId,
    room_title: &str,
    closing_summary: Option<&str>,
    closed_by_agent_name: &str,
) -> String {
    let mut lines = Vec::new();
    lines.push(format!(
        "[System Bridge: Agent room `{}` (\"{}\") was closed by {}.]",
        room_id.as_str(),
        room_title,
        closed_by_agent_name
    ));
    let trimmed_summary = closing_summary.map(str::trim).filter(|s| !s.is_empty());
    if let Some(summary) = trimmed_summary {
        lines.push(format!("Closing summary: {summary}"));
    }
    if trimmed_summary.is_none_or(|s| s.len() < 80)
        && let Ok(messages) = backend.list_comms_messages(org_id, room_id).await
        && !messages.is_empty()
    {
        let agents = backend
            .list_agents_for_org(org_id)
            .await
            .unwrap_or_default();
        lines.push("Recent room transcript:".to_string());
        let start = messages.len().saturating_sub(4);
        for msg in &messages[start..] {
            let sender = match msg.sender_kind {
                CommsMessageSenderKind::Owner => "Owner".to_string(),
                CommsMessageSenderKind::System => "System".to_string(),
                CommsMessageSenderKind::Agent => msg
                    .sender_agent_id
                    .as_ref()
                    .and_then(|aid| agents.iter().find(|a| a.id() == aid))
                    .map(|a| a.name().to_string())
                    .unwrap_or_else(|| "Agent".to_string()),
            };
            let snippet = truncate_utf8(&msg.content, 400);
            lines.push(format!("- {sender}: {snippet}"));
        }
    }
    lines.push(
        "Report the concise outcome and any next steps directly to the owner in this chat thread."
            .to_string(),
    );
    lines.join("\n")
}

fn format_participant_item(
    p: &CommsParticipantRecord,
    agents: &[Agent],
    teams: &[Team],
) -> CommsParticipantItem {
    let agent = agents.iter().find(|a| a.id() == &p.agent_id);
    let team = agent.and_then(|a| teams.iter().find(|t| t.id() == a.team_id()));
    let invited_by_name = p.invited_by_agent_id.as_ref().and_then(|inv_id| {
        agents
            .iter()
            .find(|a| a.id() == inv_id)
            .map(|a| a.name().to_string())
    });
    let team_id = agent
        .map(|a| a.team_id().clone())
        .unwrap_or_else(|| TeamId::new("team_unknown").expect("static id"));
    CommsParticipantItem {
        room_id: p.room_id.clone(),
        agent_id: p.agent_id.clone(),
        agent_name: agent
            .map(|a| a.name().to_string())
            .unwrap_or_else(|| p.agent_id.as_str().to_string()),
        agent_role: agent
            .map(|a| a.role().to_string())
            .unwrap_or_else(|| "agent".to_string()),
        team_id: team_id.clone(),
        team_name: team
            .map(|t| t.name().to_string())
            .unwrap_or_else(|| team_id.as_str().to_string()),
        is_team_lead: team.is_some_and(|t| t.lead_agent_id() == Some(&p.agent_id)),
        status: agent
            .map(|a| a.status().into())
            .unwrap_or(super::types::OwnerAgentStatus::Disabled),
        invited_by_agent_id: p.invited_by_agent_id.clone(),
        invited_by_agent_name: invited_by_name,
        invited_by_owner: p.invited_by_owner,
        joined_at: p.joined_at,
    }
}

fn format_message_item(m: &CommsMessageRecord, agents: &[Agent]) -> CommsMessageItem {
    let sender_name = match m.sender_kind {
        CommsMessageSenderKind::Owner => Some("Owner".to_string()),
        CommsMessageSenderKind::System => Some("System".to_string()),
        CommsMessageSenderKind::Agent => m.sender_agent_id.as_ref().map(|aid| {
            agents
                .iter()
                .find(|a| a.id() == aid)
                .map(|a| a.name().to_string())
                .unwrap_or_else(|| aid.as_str().to_string())
        }),
    };
    CommsMessageItem {
        id: m.id.clone(),
        room_id: m.room_id.clone(),
        seq: m.seq,
        sender_kind: m.sender_kind,
        sender_agent_id: m.sender_agent_id.clone(),
        sender_name,
        content: m.content.clone(),
        mentioned_agent_ids: m.mentioned_agent_ids.clone(),
        model: m.model.clone(),
        tool_summary_json: m.tool_summary_json.clone(),
        created_at: m.created_at,
    }
}

fn format_turn_item(t: &CommsTurnRecord, agents: &[Agent]) -> CommsTurnItem {
    let target_name = agents
        .iter()
        .find(|a| a.id() == &t.target_agent_id)
        .map(|a| a.name().to_string())
        .unwrap_or_else(|| t.target_agent_id.as_str().to_string());
    CommsTurnItem {
        id: t.id.clone(),
        room_id: t.room_id.clone(),
        target_agent_id: t.target_agent_id.clone(),
        target_agent_name: target_name,
        triggered_by_message_id: t.triggered_by_message_id.clone(),
        status: t.status,
        error_message: t.error_message.clone(),
        created_at: t.created_at,
        started_at: t.started_at,
        completed_at: t.completed_at,
    }
}

fn map_comms_err(err: CommsError) -> OwnerError {
    match err {
        CommsError::EmptyField { .. } => OwnerError::BadRequest("required room field is empty"),
        CommsError::TooLong { .. } => OwnerError::BadRequest("room field exceeds maximum length"),
        CommsError::InvalidCharacters { .. } => {
            OwnerError::BadRequest("room field contains invalid control characters")
        }
        CommsError::TooManyMentions { .. } => {
            OwnerError::BadRequest("a room message may mention at most 3 agents")
        }
        CommsError::InvalidTurnLimit { .. } => {
            OwnerError::BadRequest("room turn_limit must be between 1 and 200")
        }
        _ => OwnerError::BadRequest("invalid agent comms room parameter"),
    }
}

fn map_comms_roster_err(err: RosterError) -> OwnerError {
    match err {
        RosterError::EmptyRoomParticipants => {
            OwnerError::BadRequest("room must include at least one other active participant")
        }
        RosterError::AgentNotFound(_) => OwnerError::NotFound("agent not found in organization"),
        RosterError::AgentNotActive { .. } => {
            OwnerError::Forbidden("agent is not active in the organization roster")
        }
        RosterError::CrossOrgCommunication { .. } => {
            OwnerError::Forbidden("cross-organization communication is forbidden")
        }
        RosterError::UnauthorizedRoomParticipant { .. } => OwnerError::Forbidden(
            "participant is not reachable under the organization communication topology",
        ),
        RosterError::CrossTeamRoomUnauthorized { .. } => {
            OwnerError::Forbidden("only a team lead or executive may open a cross-team room")
        }
        RosterError::NotRoomParticipant { .. } => {
            OwnerError::Forbidden("agent is not a participant in this room")
        }
        RosterError::InviteUnauthorized { .. } => {
            OwnerError::Forbidden("only a team lead or executive may invite participants to a room")
        }
        RosterError::AlreadyRoomParticipant { .. } => {
            OwnerError::Conflict("agent is already a participant in this room")
        }
        RosterError::InviteeOutOfSubtree { .. } => OwnerError::Forbidden(
            "inviter may only invite active agents from their own team or reporting subtree",
        ),
        _ => OwnerError::Forbidden("communication topology authorization failed"),
    }
}

fn generate_hex_id(prefix: &str) -> Result<String, OwnerError> {
    let mut bytes = [0u8; 12];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| OwnerError::Internal)?;
    let mut out = String::with_capacity(prefix.len() + 24);
    out.push_str(prefix);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    Ok(out)
}

fn redact_and_validate_title(
    ai_service: &WorkspaceAiService,
    raw: &str,
) -> Result<String, OwnerError> {
    let valid_raw = validate_comms_room_title(raw).map_err(map_comms_err)?;
    let (redacted, _) = ai_service.redact_text(&valid_raw);
    validate_comms_room_title(&redacted).map_err(map_comms_err)
}

fn redact_and_validate_topic(
    ai_service: &WorkspaceAiService,
    raw: &str,
) -> Result<String, OwnerError> {
    let valid_raw = validate_comms_room_topic(raw).map_err(map_comms_err)?;
    if valid_raw.is_empty() {
        return Ok(String::new());
    }
    let (redacted, _) = ai_service.redact_text(&valid_raw);
    validate_comms_room_topic(&redacted).map_err(map_comms_err)
}

fn redact_and_validate_message_content(
    ai_service: &WorkspaceAiService,
    raw: &str,
) -> Result<String, OwnerError> {
    let valid_raw = validate_comms_message_content(raw).map_err(map_comms_err)?;
    let (redacted, _) = ai_service.redact_text(&valid_raw);
    validate_comms_message_content(&redacted).map_err(map_comms_err)
}

fn build_silent_empty_turn_error_message(
    ai_service: &WorkspaceAiService,
    tool_calls: &[Value],
    declined_approvals: &[String],
) -> String {
    let mut failed_tools: Vec<String> = Vec::new();
    for entry in tool_calls {
        let succeeded = entry
            .get("succeeded")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        if !succeeded {
            let raw_name = entry
                .get("tool_name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("unknown_tool");
            let (redacted_name, _) = ai_service.redact_text(raw_name);
            let name = truncate_utf8(redacted_name.trim(), 64);
            let safe_name = if name.is_empty() {
                "unknown_tool".to_string()
            } else {
                name
            };
            let summary = entry
                .get("summary")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|raw_s| {
                    let (redacted_s, _) = ai_service.redact_text(raw_s);
                    truncate_utf8(redacted_s.trim(), 80)
                })
                .filter(|s| !s.is_empty());
            let label = match summary {
                Some(s) => format!("{safe_name}: {s}"),
                None => safe_name,
            };
            if failed_tools.len() < 4 && !failed_tools.contains(&label) {
                failed_tools.push(label);
            }
        }
    }

    let raw_msg = if !failed_tools.is_empty() {
        let failed_tools_summary = truncate_utf8(&failed_tools.join("; "), 240);
        format!(
            "Agent turn ended without posting a response after a tool call was blocked or failed ({failed_tools_summary}). Agent comms rooms permit safe read-only inspection and require owner approval for mutations."
        )
    } else if !declined_approvals.is_empty() {
        let mut unique_declines: Vec<String> = Vec::new();
        for d in declined_approvals {
            let (redacted_d, _) = ai_service.redact_text(d);
            let clean_d = truncate_utf8(redacted_d.trim(), 160);
            if !clean_d.is_empty()
                && unique_declines.len() < 3
                && !unique_declines.contains(&clean_d)
            {
                unique_declines.push(clean_d);
            }
        }
        if unique_declines.is_empty() {
            "Agent turn ended without posting a response.".to_string()
        } else {
            let declined_summary = truncate_utf8(&unique_declines.join("; "), 240);
            format!(
                "Agent turn ended without posting a response after a permission request was declined ({declined_summary}). Agent comms rooms permit safe read-only inspection and require owner approval for mutations."
            )
        }
    } else {
        "Agent turn ended without posting a response.".to_string()
    };

    let (safe_msg, _) = ai_service.redact_text(&raw_msg);
    truncate_utf8(safe_msg.trim(), 512)
}

fn format_decision_card_resolution_owner_message(record: &DecisionCardRecord) -> Option<String> {
    let resolution_rec = record.card.resolution()?;
    let resolution_action = record
        .inbox_metadata
        .get("resolution_action")
        .and_then(Value::as_str);
    let selected_option = record
        .inbox_metadata
        .get("resolution_selected_option")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let resolution_note = record
        .inbox_metadata
        .get("resolution_note")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let formatted = match &resolution_rec.resolution {
        DecisionResolution::Answered { answer } => {
            let trimmed_answer = answer.trim();
            if resolution_action == Some("request_changes") {
                let body = resolution_note.unwrap_or(trimmed_answer);
                format!("Owner requested changes on Decision Card:\n\n{body}")
            } else if let Some(opt) = selected_option {
                if let Some(note) = resolution_note {
                    format!("Owner responded to Decision Card (selected: {opt}):\n\n{note}")
                } else if !trimmed_answer.is_empty() && trimmed_answer != opt {
                    format!(
                        "Owner responded to Decision Card (selected: {opt}):\n\n{trimmed_answer}"
                    )
                } else {
                    format!("Owner responded to Decision Card:\n\nSelected option: {opt}")
                }
            } else {
                format!("Owner responded to Decision Card:\n\n{trimmed_answer}")
            }
        }
        DecisionResolution::Approved { note } => {
            let trimmed_note = note
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or(resolution_note);
            match (selected_option, trimmed_note) {
                (Some(opt), Some(n)) if n != opt => {
                    format!("Owner approved Decision Card (selected: {opt}):\n\n{n}")
                }
                (Some(opt), _) => {
                    format!("Owner approved Decision Card:\n\nSelected option: {opt}")
                }
                (None, Some(n)) => format!("Owner approved Decision Card:\n\n{n}"),
                (None, None) => "Owner approved Decision Card.".to_string(),
            }
        }
        DecisionResolution::ExactPlanApproved {
            approved_plan_sha256,
            note,
        } => {
            let trimmed_note = note
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or(resolution_note);
            match trimmed_note {
                Some(n) => format!(
                    "Owner approved exact plan ({}):\n\n{n}",
                    approved_plan_sha256.as_str()
                ),
                None => format!(
                    "Owner approved exact plan ({}).",
                    approved_plan_sha256.as_str()
                ),
            }
        }
        DecisionResolution::EscalationResolved { note } => {
            let trimmed_note = note.trim();
            let effective_note = if !trimmed_note.is_empty() {
                Some(trimmed_note)
            } else {
                resolution_note
            };
            match (selected_option, effective_note) {
                (Some(opt), Some(n)) if n != opt => {
                    format!("Owner resolved Decision Card escalation (selected: {opt}):\n\n{n}")
                }
                (Some(opt), _) => {
                    format!("Owner resolved Decision Card escalation:\n\nSelected option: {opt}")
                }
                (None, Some(n)) => {
                    format!("Owner resolved Decision Card escalation:\n\n{n}")
                }
                (None, None) => "Owner resolved Decision Card escalation.".to_string(),
            }
        }
        DecisionResolution::HoldReconciled { outcome, note } => {
            let outcome_label = terminal_outcome_str(*outcome);
            let trimmed_note = note.trim();
            if trimmed_note.is_empty() {
                format!("Owner reconciled Decision Card hold ({outcome_label}).")
            } else {
                format!("Owner reconciled Decision Card hold ({outcome_label}):\n\n{trimmed_note}")
            }
        }
        DecisionResolution::Rejected { reason } => {
            let trimmed_reason = reason.trim();
            if trimmed_reason.is_empty() {
                "Owner rejected Decision Card.".to_string()
            } else {
                format!("Owner rejected Decision Card:\n\n{trimmed_reason}")
            }
        }
        DecisionResolution::Superseded { .. } | DecisionResolution::Expired => return None,
    };

    Some(formatted)
}

fn truncate_utf8(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    input[..end].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ServerConfig;
    use crate::owner::NoopChatWorktreeManager;
    use crate::owner::backend::ClaimNextCommsTurnResult;
    use crate::owner::memory::InMemoryOwnerBackend;
    use crate::owner::providers::ProviderSetupService;
    use crate::runtime::HarnessProviderRegistry;
    use dispatch_core::RuntimeKind;

    #[tokio::test]
    async fn comms_subscription_does_not_keep_broadcast_sender_alive() {
        let org = OrgId::new("org_stream").unwrap();
        let mut sub = CommsRuntimeEngine::new().subscribe_org(&org);
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), sub.recv()).await,
            Ok(Err(broadcast::error::RecvError::Closed))
        ));
    }

    struct WakeTestFixture {
        backend: Arc<InMemoryOwnerBackend>,
        owner: OwnerService,
        auth: AuthService,
        ai_service: WorkspaceAiService,
        chat_runtime: ChatRuntimeEngine,
        hosts: HostService,
        org_id: OrgId,
        room_id: RoomId,
        remote_turn_id: RoomTurnId,
        queued_turn_id: RoomTurnId,
    }

    async fn setup_wake_test_fixture(claim_first_turn_as_remote: bool) -> WakeTestFixture {
        let backend = Arc::new(InMemoryOwnerBackend::new());
        let org_id = OrgId::new("org_wake_retry").unwrap();
        let team_id = TeamId::new("team_wake_retry").unwrap();
        let agent_a = AgentId::new("agent_wake_a").unwrap();
        let agent_b = AgentId::new("agent_wake_b").unwrap();

        backend
            .seed_organization(
                Organization::new(org_id.clone(), "Wake Retry Org", "wake-retry-org").unwrap(),
            )
            .await
            .unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "CORE").unwrap())
            .await
            .unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_a.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    "Agent A",
                    "Lead",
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
                    "Agent B",
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let room_id = RoomId::new("room_wake_retry_1").unwrap();
        let now = Utc::now();
        backend
            .create_comms_room(&NewCommsRoomInput {
                room: CommsRoomRecord {
                    id: room_id.clone(),
                    org_id: org_id.clone(),
                    title: "Wake Retry Room".to_string(),
                    topic: String::new(),
                    kind: CommsRoomKind::IntraTeam,
                    status: CommsRoomStatus::Active,
                    pause_reason: None,
                    created_by_agent_id: None,
                    created_by_owner: true,
                    parent_chat_session_id: None,
                    product_id: None,
                    project_id: None,
                    ticket_id: None,
                    turn_count: 0,
                    turn_limit: DEFAULT_COMMS_ROOM_TURN_LIMIT,
                    escalation_card_id: None,
                    created_at: now,
                    updated_at: now,
                    closed_at: None,
                },
                participants: vec![
                    CommsParticipantRecord {
                        room_id: room_id.clone(),
                        agent_id: agent_a.clone(),
                        org_id: org_id.clone(),
                        invited_by_agent_id: None,
                        invited_by_owner: true,
                        joined_at: now,
                    },
                    CommsParticipantRecord {
                        room_id: room_id.clone(),
                        agent_id: agent_b.clone(),
                        org_id: org_id.clone(),
                        invited_by_agent_id: None,
                        invited_by_owner: true,
                        joined_at: now,
                    },
                ],
            })
            .await
            .unwrap();

        let msg_id = RoomMessageId::new("rmsg_wake_retry_1").unwrap();
        let remote_turn_id = RoomTurnId::new("rturn_wake_remote").unwrap();
        let queued_turn_id = RoomTurnId::new("rturn_wake_queued").unwrap();
        backend
            .append_comms_message_and_enqueue_turns(
                &AppendCommsMessageInput {
                    id: msg_id.clone(),
                    org_id: org_id.clone(),
                    room_id: room_id.clone(),
                    sender_kind: CommsMessageSenderKind::Owner,
                    sender_agent_id: None,
                    turn_id: None,
                    content: "Check transient wake retry".to_string(),
                    mentioned_agent_ids: vec![agent_a.clone(), agent_b.clone()],
                    model: None,
                    tool_summary_json: None,
                    resume_from_owner_input: false,
                    expected_escalation_card_id: None,
                    require_no_escalation_card: false,
                    allow_non_active_for_close: false,
                    delivery_events: Vec::new(),
                },
                &[
                    EnqueueCommsTurnInput {
                        id: remote_turn_id.clone(),
                        org_id: org_id.clone(),
                        room_id: room_id.clone(),
                        target_agent_id: agent_a,
                        triggered_by_message_id: msg_id.clone(),
                    },
                    EnqueueCommsTurnInput {
                        id: queued_turn_id.clone(),
                        org_id: org_id.clone(),
                        room_id: room_id.clone(),
                        target_agent_id: agent_b,
                        triggered_by_message_id: msg_id,
                    },
                ],
            )
            .await
            .unwrap();

        if claim_first_turn_as_remote {
            let claimed = backend
                .claim_next_queued_comms_turn(&org_id, &room_id)
                .await
                .unwrap();
            assert!(matches!(claimed, ClaimNextCommsTurnResult::Claimed { .. }));
        }

        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(backend.clone(), Arc::clone(&cfg));
        let auth = AuthService::in_memory(cfg);
        let ai_service = WorkspaceAiService::unconfigured();
        let providers = ProviderSetupService::in_memory_default();
        let hosts = providers.build_host_service();
        let chat_runtime = ChatRuntimeEngine::new(
            HarnessProviderRegistry::default_unconfigured(),
            Arc::new(NoopChatWorktreeManager),
        )
        .with_host_service(hosts.clone());

        WakeTestFixture {
            backend,
            owner,
            auth,
            ai_service,
            chat_runtime,
            hosts,
            org_id,
            room_id,
            remote_turn_id,
            queued_turn_id,
        }
    }

    impl WakeTestFixture {
        async fn claim(&self, engine: &CommsRuntimeEngine) -> (CommsRoomRecord, CommsTurnRecord) {
            let ClaimNextCommsTurnResult::Claimed { room, turn } = engine
                .claim_next_queued_comms_turn_for_worker(
                    self.backend.as_ref(),
                    &self.org_id,
                    &self.room_id,
                )
                .await
                .unwrap()
            else {
                panic!("expected claimed turn")
            };
            (room, turn)
        }

        fn install_provider(&mut self) -> Arc<crate::runtime::MockHarnessProvider> {
            let mock = Arc::new(crate::runtime::MockHarnessProvider::new(
                RuntimeKind::Codex,
                Default::default(),
            ));
            self.chat_runtime = self.chat_runtime.clone().with_provider(mock.clone());
            mock
        }

        async fn first_turn(&self) -> CommsTurnRecord {
            self.backend
                .list_comms_turns(&self.org_id, &self.room_id)
                .await
                .unwrap()
                .into_iter()
                .find(|t| t.id == self.remote_turn_id)
                .unwrap()
        }
    }

    #[tokio::test]
    async fn comms_terminal_requires_a_winning_commit_even_for_same_status() {
        for winner in [
            None,
            Some(CommsTurnStatus::Cancelled),
            Some(CommsTurnStatus::Completed),
        ] {
            let f = setup_wake_test_fixture(true).await;
            let engine = CommsRuntimeEngine::new();
            let turn = f.first_turn().await;
            if let Some(status) = winner {
                f.backend
                    .complete_comms_turn(&CompleteCommsTurnInput {
                        org_id: f.org_id.clone(),
                        room_id: f.room_id.clone(),
                        turn_id: turn.id.clone(),
                        status,
                        error_message: None,
                    })
                    .await
                    .unwrap();
            } else {
                f.backend.fail_after("transition_comms_turn", 0);
            }
            let mut stream = engine.subscribe_org(&f.org_id);
            engine
                .finish_turn(
                    f.backend.as_ref(),
                    &f.ai_service,
                    &f.org_id,
                    &f.room_id,
                    &turn,
                    CommsTurnStatus::Completed,
                    None,
                    "turn_completed",
                )
                .await;
            assert_eq!(
                f.first_turn().await.status,
                winner.unwrap_or(CommsTurnStatus::Running)
            );
            assert!(matches!(
                stream.rx.as_mut().unwrap().try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            ));
            assert!(
                f.backend
                    .list_comms_events_filtered(&f.org_id, &f.room_id, 0, true, 100)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn comms_storage_failures_never_cancel_participants_or_post_fallback_replies() {
        for (op, skip) in [
            ("get_agent", 0),
            ("get_linked_host", 0),
            ("list_agents_for_org", 0),
            ("list_teams_for_org", 0),
            ("list_agent_metadata_for_org", 0),
            ("list_comms_participants", 0),
            ("list_comms_messages", 0),
            ("list_comms_messages", 1),
            ("list_comms_participants", 1),
            ("list_agents_for_org", 1),
        ] {
            let mut f = setup_wake_test_fixture(false).await;
            let mock = f.install_provider();
            let engine = CommsRuntimeEngine::new();
            let (room, turn) = f.claim(&engine).await;
            f.backend.fail_after(op, skip);
            engine
                .execute_claimed_turn(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    room,
                    turn,
                )
                .await;
            let first = f.first_turn().await;
            assert_eq!(first.status, CommsTurnStatus::Failed, "{op} after {skip}");
            assert!(
                first.error_message.unwrap().contains("Storage error"),
                "{op}"
            );
            assert_eq!(mock.calls().len(), skip, "{op}");
            f.backend.clear_failure();
            assert_eq!(
                f.backend
                    .list_comms_messages(&f.org_id, &f.room_id)
                    .await
                    .unwrap()
                    .len(),
                1
            );
            let events = f
                .backend
                .list_comms_events_filtered(&f.org_id, &f.room_id, 0, true, 100)
                .await
                .unwrap();
            assert_eq!(events.last().unwrap().event_type, "turn_failed");
            assert!(!events.iter().any(|e| e.event_type == "message_posted"));
        }
    }

    #[tokio::test]
    async fn comms_fallback_append_error_is_reported_as_a_failed_reply() {
        let mut f = setup_wake_test_fixture(false).await;
        let mock = f.install_provider();
        let engine = CommsRuntimeEngine::new();
        let (room, turn) = f.claim(&engine).await;
        f.backend
            .fail_after("append_comms_message_and_enqueue_turns_checked", 0);
        engine
            .execute_claimed_turn(
                &f.owner,
                &f.auth,
                &f.ai_service,
                &f.chat_runtime,
                &f.hosts,
                room,
                turn,
            )
            .await;
        assert_eq!(mock.calls().len(), 1);
        let first = f.first_turn().await;
        assert_eq!(first.status, CommsTurnStatus::Failed);
        assert!(
            first
                .error_message
                .unwrap()
                .contains("Failed to save room reply")
        );
        let events = f
            .backend
            .list_comms_events_filtered(&f.org_id, &f.room_id, 0, true, 100)
            .await
            .unwrap();
        assert_eq!(events.last().unwrap().event_type, "turn_failed");
        assert!(!events.iter().any(|e| e.event_type == "message_posted"));
    }

    #[tokio::test]
    async fn startup_room_read_error_still_wakes_the_worker() {
        let mut f = setup_wake_test_fixture(false).await;
        f.install_provider();
        let engine = CommsRuntimeEngine::new();
        f.backend.fail_after("get_comms_room", 0);
        engine
            .recover_stale_turns(&f.owner, &f.auth, &f.ai_service, &f.chat_runtime, &f.hosts)
            .await
            .unwrap();
        f.backend.clear_failure();
        tokio::time::timeout(Duration::from_secs(3), async {
            while f.first_turn().await.status != CommsTurnStatus::Completed {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("worker must drain after the room read recovers");
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_during_final_confirmation_requeues_without_announcing_start() {
        let mut f = setup_wake_test_fixture(false).await;
        let mock = f.install_provider();
        let engine = CommsRuntimeEngine::new();
        *engine.test_fail_renew_lease_skip.lock().unwrap() = 1;
        *engine.test_fail_renew_lease_remaining.lock().unwrap() = 3;
        let (room, turn) = f.claim(&engine).await;
        let run = engine.execute_claimed_turn(
            &f.owner,
            &f.auth,
            &f.ai_service,
            &f.chat_runtime,
            &f.hosts,
            room,
            turn,
        );
        tokio::pin!(run);
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut run)
                .await
                .is_err()
        );
        assert_eq!(engine.test_renew_lease_calls.load(Ordering::SeqCst), 2);
        engine.shutdown();
        run.await;
        assert_eq!(f.first_turn().await.status, CommsTurnStatus::Queued);
        assert!(mock.calls().is_empty());
        let events = f
            .backend
            .list_comms_events_filtered(&f.org_id, &f.room_id, 0, true, 100)
            .await
            .unwrap();
        assert!(
            !events
                .iter()
                .any(|event| event.event_type == "turn_started")
        );
    }

    #[tokio::test]
    async fn comms_peer_recovery_and_host_wait_respect_the_claim_lease() {
        let mut f = setup_wake_test_fixture(false).await;
        let mock = f.install_provider();
        let engine = CommsRuntimeEngine::new();
        let (room, turn) = f.claim(&engine).await;
        assert!(turn.leased_until.is_some_and(|until| until > Utc::now()));
        let peer = CommsRuntimeEngine::new();
        assert_eq!(
            peer.recover_stale_turns(&f.owner, &f.auth, &f.ai_service, &f.chat_runtime, &f.hosts)
                .await
                .unwrap(),
            0
        );
        assert_eq!(f.first_turn().await.status, CommsTurnStatus::Running);
        // A stale startup snapshot must lose even if a lease was only just renewed.
        assert!(
            !peer
                .finish_turn_with_reconcile(
                    f.backend.as_ref(),
                    &f.ai_service,
                    &f.org_id,
                    &f.room_id,
                    &turn,
                    CommsTurnStatus::Interrupted,
                    None,
                    "turn_interrupted",
                    true
                )
                .await
        );
        peer.shutdown();
        let host = dispatch_core::HostId::local();
        let scheduler = f.hosts.scheduler();
        let HostSlotAcquireOutcome::Acquired(blocker) = scheduler
            .acquire(
                f.org_id.clone(),
                host.clone(),
                Some(1),
                Arc::new(Notify::new()),
            )
            .await
        else {
            panic!("missing permit")
        };
        let run = engine.execute_claimed_turn(
            &f.owner,
            &f.auth,
            &f.ai_service,
            &f.chat_runtime,
            &f.hosts,
            room,
            turn.clone(),
        );
        let interrupt = async {
            while scheduler.snapshot(&f.org_id, &host).queued_runs == 0 {
                tokio::task::yield_now().await;
            }
            f.backend
                .complete_comms_turn(&CompleteCommsTurnInput {
                    org_id: f.org_id.clone(),
                    room_id: f.room_id.clone(),
                    turn_id: turn.id,
                    status: CommsTurnStatus::Interrupted,
                    error_message: Some("peer won".into()),
                })
                .await
                .unwrap();
            drop(blocker);
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(run, interrupt);
        })
        .await
        .unwrap();
        assert!(mock.calls().is_empty());
        assert_eq!(f.first_turn().await.status, CommsTurnStatus::Interrupted);
        assert_eq!(scheduler.snapshot(&f.org_id, &host).active_runs, 0);
        assert!(
            f.backend
                .list_comms_events_filtered(&f.org_id, &f.room_id, 0, true, 100)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn comms_heartbeats_tolerate_transient_errors_but_stop_at_lease_expiry() {
        for waiting_for_host in [true, false] {
            for persistent in [false, true] {
                let mut f = setup_wake_test_fixture(false).await;
                let mock = f.install_provider();
                let engine = CommsRuntimeEngine::new()
                    .with_turn_timeout(Duration::from_millis(1500))
                    .with_orphan_running_grace(Duration::ZERO);
                let blocker = if waiting_for_host {
                    let HostSlotAcquireOutcome::Acquired(permit) = f
                        .hosts
                        .scheduler()
                        .acquire(
                            f.org_id.clone(),
                            dispatch_core::HostId::local(),
                            Some(1),
                            Arc::new(Notify::new()),
                        )
                        .await
                    else {
                        panic!("missing permit")
                    };
                    Some(permit)
                } else {
                    // Both pre-dispatch confirmations succeed before the outage.
                    *engine.test_fail_renew_lease_skip.lock().unwrap() = 2;
                    mock.push_behavior(crate::runtime::MockTurnBehavior::Complete {
                        events: vec![],
                        final_text: "reply".into(),
                        model: None,
                        new_handle: None,
                        delay: Duration::from_millis(1800),
                    });
                    None
                };
                *engine.test_fail_renew_lease_remaining.lock().unwrap() =
                    if persistent { usize::MAX } else { 5 };
                let (room, turn) = f.claim(&engine).await;
                let run = engine.execute_claimed_turn(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    room,
                    turn,
                );
                tokio::pin!(run);
                let start = tokio::time::Instant::now();
                assert!(
                    tokio::time::timeout(Duration::from_millis(1450), &mut run)
                        .await
                        .is_err()
                );
                assert!(engine.test_renew_lease_calls.load(Ordering::SeqCst) >= 6);
                assert_eq!(mock.calls().is_empty(), waiting_for_host);
                assert_eq!(f.first_turn().await.status, CommsTurnStatus::Running);
                if persistent {
                    tokio::time::timeout(Duration::from_millis(75), run)
                        .await
                        .unwrap();
                    assert!(start.elapsed() >= engine.lease_duration());
                    let first = f.first_turn().await;
                    if waiting_for_host {
                        assert_eq!(first.status, CommsTurnStatus::Failed);
                        assert!(mock.calls().is_empty());
                    } else {
                        assert_eq!(first.status, CommsTurnStatus::Interrupted);
                        assert_eq!(
                            first.error_message.as_deref(),
                            Some("Lost comms turn lease during execution")
                        );
                    }
                } else {
                    // One good renewal must extend the deadline past the original lease.
                    assert!(
                        tokio::time::timeout(Duration::from_millis(200), &mut run)
                            .await
                            .is_err()
                    );
                    drop(blocker);
                    tokio::time::timeout(Duration::from_millis(300), run)
                        .await
                        .unwrap();
                    assert_eq!(f.first_turn().await.status, CommsTurnStatus::Completed);
                    assert_eq!(mock.calls().len(), 1);
                }
            }
        }
    }

    #[tokio::test]
    async fn comms_host_wait_renews_short_lease_and_shutdown_refunds_claim() {
        for shutdown in [false, true] {
            let mut f = setup_wake_test_fixture(false).await;
            let mock = f.install_provider();
            let engine = CommsRuntimeEngine::new()
                .with_turn_timeout(Duration::from_millis(300))
                .with_orphan_running_grace(Duration::ZERO);
            let host = dispatch_core::HostId::local();
            let scheduler = f.hosts.scheduler();
            let HostSlotAcquireOutcome::Acquired(blocker) = scheduler
                .acquire(
                    f.org_id.clone(),
                    host.clone(),
                    Some(1),
                    Arc::new(Notify::new()),
                )
                .await
            else {
                panic!("missing permit")
            };
            let (room, turn) = f.claim(&engine).await;
            let run = engine.execute_claimed_turn(
                &f.owner,
                &f.auth,
                &f.ai_service,
                &f.chat_runtime,
                &f.hosts,
                room,
                turn.clone(),
            );
            let release = async {
                while scheduler.snapshot(&f.org_id, &host).queued_runs == 0 {
                    tokio::task::yield_now().await;
                }
                if shutdown {
                    engine.shutdown();
                } else {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    assert!(turn.leased_until.unwrap() < Utc::now());
                    assert!(f.first_turn().await.leased_until.unwrap() > Utc::now());
                    assert!(mock.calls().is_empty());
                }
                drop(blocker);
            };
            tokio::time::timeout(Duration::from_secs(4), async {
                tokio::join!(run, release);
            })
            .await
            .unwrap();
            let first = f.first_turn().await;
            if shutdown {
                assert!(mock.calls().is_empty());
                assert_eq!(first.status, CommsTurnStatus::Queued);
                assert!(first.started_at.is_none() && first.leased_until.is_none());
                let events = f
                    .backend
                    .list_comms_events_filtered(&f.org_id, &f.room_id, 0, true, 100)
                    .await
                    .unwrap();
                assert!(
                    !events
                        .iter()
                        .any(|event| event.event_type == "turn_started")
                );
                assert!(!f.backend.requeue_claimed_comms_turn(&turn).await.unwrap());
                let (room, restarted) = f.claim(&CommsRuntimeEngine::new()).await;
                assert_eq!(room.turn_count, 1);
                assert_eq!(restarted.id, turn.id);
            } else {
                assert_eq!(mock.calls().len(), 1);
                assert_eq!(first.status, CommsTurnStatus::Completed);
            }
            assert_eq!(scheduler.snapshot(&f.org_id, &host).active_runs, 0);
        }
    }

    #[tokio::test]
    async fn stale_comms_worker_cannot_post_fallback_or_enqueue_mentions() {
        let mut f = setup_wake_test_fixture(false).await;
        let mock = f.install_provider();
        mock.push_behavior(crate::runtime::MockTurnBehavior::Complete {
            events: vec![],
            final_text: "Please check @agent_wake_b".into(),
            model: None,
            new_handle: None,
            delay: Duration::from_millis(100),
        });
        let engine = CommsRuntimeEngine::new();
        let (room, turn) = f.claim(&engine).await;
        let run = engine.execute_claimed_turn(
            &f.owner,
            &f.auth,
            &f.ai_service,
            &f.chat_runtime,
            &f.hosts,
            room,
            turn.clone(),
        );
        let recover = async {
            while mock.calls().is_empty() {
                tokio::task::yield_now().await;
            }
            f.backend
                .complete_comms_turn(&CompleteCommsTurnInput {
                    org_id: f.org_id.clone(),
                    room_id: f.room_id.clone(),
                    turn_id: turn.id,
                    status: CommsTurnStatus::Interrupted,
                    error_message: Some("peer recovered turn".into()),
                })
                .await
                .unwrap();
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(run, recover);
        })
        .await
        .unwrap();
        assert_eq!(f.first_turn().await.status, CommsTurnStatus::Interrupted);
        assert_eq!(
            f.backend
                .list_comms_messages(&f.org_id, &f.room_id)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            f.backend
                .list_comms_turns(&f.org_id, &f.room_id)
                .await
                .unwrap()
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn scoped_approval_lookup_errors_cannot_fall_back_to_inline_approval() {
        for operation in ["get_project", "get_ticket"] {
            let f = setup_wake_test_fixture(false).await;
            let engine = CommsRuntimeEngine::new();
            let (mut room, turn) = f.claim(&engine).await;
            if operation == "get_project" {
                room.project_id = Some(dispatch_core::ProjectId::new("project_lookup").unwrap());
            } else {
                room.ticket_id = Some(dispatch_core::TicketId::new("ticket_lookup").unwrap());
            }
            f.backend.fail_after(operation, 0);
            let bridge = CommsRoomApprovalBridge {
                engine,
                backend: f.backend,
                auth: f.auth,
                ai_service: f.ai_service,
                org_id: f.org_id,
                room,
                turn_id: turn.id,
                target_agent_id: turn.target_agent_id,
                approval_timeout: None,
                interrupt_flag: Arc::new(AtomicBool::new(false)),
                interrupt_reason: Arc::new(StdMutex::new(None)),
                token_id_slot: Arc::new(StdMutex::new(None)),
            };
            assert!(
                bridge
                    .request_approval(ChatApprovalRequest {
                        action: ActionType::RunTests,
                        summary: "Check project".into(),
                        repository: None,
                    })
                    .await
                    .is_none(),
                "{operation}"
            );
        }
    }

    #[tokio::test]
    async fn expired_comms_lease_cannot_be_revived_for_provider_dispatch() {
        let mut f = setup_wake_test_fixture(false).await;
        let mock = f.install_provider();
        let engine = CommsRuntimeEngine::new();
        let ClaimNextCommsTurnResult::Claimed { room, turn } = f
            .backend
            .claim_next_queued_comms_turn_with_lease(
                &f.org_id,
                &f.room_id,
                Some(ChronoDuration::seconds(-1)),
            )
            .await
            .unwrap()
        else {
            panic!("expected claimed turn")
        };
        engine
            .execute_claimed_turn(
                &f.owner,
                &f.auth,
                &f.ai_service,
                &f.chat_runtime,
                &f.hosts,
                room,
                turn,
            )
            .await;
        assert!(mock.calls().is_empty());
        assert_eq!(f.first_turn().await.status, CommsTurnStatus::Failed);
    }

    #[tokio::test]
    async fn lease_expiry_wake_retries_transient_backend_errors_and_recovers_queued_turn() {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_millis(80))
            .with_orphan_running_grace(Duration::ZERO)
            .with_lease_wake_retry_base_delay(Duration::from_millis(15));

        // Inject 1 transient `get_comms_room` failure followed by 1 transient `list_comms_turns`
        // failure during wake verification.
        *engine
            .test_fail_wake_get_comms_room_remaining
            .lock()
            .unwrap() = 1;
        *engine
            .test_fail_wake_list_comms_turns_remaining
            .lock()
            .unwrap() = 1;

        assert!(engine.schedule_lease_expiry_wake(
            f.owner.clone(),
            f.auth.clone(),
            f.ai_service.clone(),
            f.chat_runtime.clone(),
            f.hosts.clone(),
            f.org_id.clone(),
            f.room_id.clone(),
            Duration::from_millis(90),
        ));

        let turns = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let turns = f
                    .backend
                    .list_comms_turns(&f.org_id, &f.room_id)
                    .await
                    .unwrap();
                let remote = turns.iter().find(|t| t.id == f.remote_turn_id).unwrap();
                let queued = turns.iter().find(|t| t.id == f.queued_turn_id).unwrap();
                if remote.status == CommsTurnStatus::Failed
                    && !queued.status.is_active()
                    && engine.active_room_slot_count() == 0
                    && engine.pending_lease_wake_count() == 0
                {
                    break turns;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("transient backend errors during lease-expiry wake must reschedule and recover");

        assert_eq!(
            *engine
                .test_fail_wake_get_comms_room_remaining
                .lock()
                .unwrap(),
            0
        );
        assert_eq!(
            *engine
                .test_fail_wake_list_comms_turns_remaining
                .lock()
                .unwrap(),
            0
        );
        let remote = turns.iter().find(|t| t.id == f.remote_turn_id).unwrap();
        assert_eq!(remote.status, CommsTurnStatus::Failed);
        assert_eq!(
            remote.error_message.as_deref(),
            Some("Recovered stale running turn")
        );
        let queued = turns.iter().find(|t| t.id == f.queued_turn_id).unwrap();
        assert!(!queued.status.is_active());
        assert_eq!(engine.pending_lease_wake_count(), 0);
    }

    #[tokio::test]
    async fn lease_expiry_wake_stops_cleanly_at_retry_bound_on_persistent_backend_error() {
        let expected_calls = 1 + usize::from(MAX_LEASE_WAKE_RETRIES);

        // 1. Persistent `get_comms_room` failure stops after MAX_LEASE_WAKE_RETRIES retries.
        let f1 = setup_wake_test_fixture(true).await;
        let engine1 = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_millis(60))
            .with_orphan_running_grace(Duration::ZERO)
            .with_lease_wake_retry_base_delay(Duration::from_millis(10));
        *engine1
            .test_fail_wake_get_comms_room_remaining
            .lock()
            .unwrap() = 100;

        assert!(engine1.schedule_lease_expiry_wake(
            f1.owner.clone(),
            f1.auth.clone(),
            f1.ai_service.clone(),
            f1.chat_runtime.clone(),
            f1.hosts.clone(),
            f1.org_id.clone(),
            f1.room_id.clone(),
            Duration::from_millis(50),
        ));

        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if engine1
                    .test_wake_get_comms_room_calls
                    .load(Ordering::SeqCst)
                    == expected_calls
                    && engine1.pending_lease_wake_count() == 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("persistent get_comms_room failure must stop after MAX_LEASE_WAKE_RETRIES");

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(
            engine1
                .test_wake_get_comms_room_calls
                .load(Ordering::SeqCst),
            expected_calls,
            "exhausted retries must not schedule additional wake attempts"
        );
        assert_eq!(engine1.pending_lease_wake_count(), 0);

        // 2. Persistent `list_comms_turns` failure stops after MAX_LEASE_WAKE_RETRIES retries.
        let f2 = setup_wake_test_fixture(true).await;
        let engine2 = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_millis(60))
            .with_orphan_running_grace(Duration::ZERO)
            .with_lease_wake_retry_base_delay(Duration::from_millis(10));
        *engine2
            .test_fail_wake_list_comms_turns_remaining
            .lock()
            .unwrap() = 100;

        assert!(engine2.schedule_lease_expiry_wake(
            f2.owner.clone(),
            f2.auth.clone(),
            f2.ai_service.clone(),
            f2.chat_runtime.clone(),
            f2.hosts.clone(),
            f2.org_id.clone(),
            f2.room_id.clone(),
            Duration::from_millis(50),
        ));

        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if engine2
                    .test_wake_list_comms_turns_calls
                    .load(Ordering::SeqCst)
                    == expected_calls
                    && engine2.pending_lease_wake_count() == 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("persistent list_comms_turns failure must stop after MAX_LEASE_WAKE_RETRIES");

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(
            engine2
                .test_wake_list_comms_turns_calls
                .load(Ordering::SeqCst),
            expected_calls
        );
        assert_eq!(engine2.pending_lease_wake_count(), 0);
    }

    #[tokio::test]
    async fn release_slot_and_recheck_queued_schedules_retry_wake_on_transient_backend_error() {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_millis(100))
            .with_orphan_running_grace(Duration::ZERO)
            .with_lease_wake_retry_base_delay(Duration::from_millis(20));

        // Direct unit check: both `get_comms_room` and `list_comms_turns` errors return
        // `RecheckOutcome::ScheduleRetryWake` instead of `RecheckOutcome::Exit`.
        let key = (f.org_id.clone(), f.room_id.clone());
        {
            engine.room_slots.lock().unwrap().insert(key.clone());
            let mut guard = RoomSlotGuard {
                slots: Arc::clone(&engine.room_slots),
                key: key.clone(),
                released: false,
            };
            *engine
                .test_fail_wake_get_comms_room_remaining
                .lock()
                .unwrap() = 1;
            let outcome = engine
                .release_slot_and_recheck_queued(
                    f.backend.as_ref(),
                    &f.org_id,
                    &f.room_id,
                    &mut guard,
                )
                .await;
            assert!(matches!(outcome, RecheckOutcome::ScheduleRetryWake));
            assert_eq!(engine.active_room_slot_count(), 0);
        }
        {
            engine.room_slots.lock().unwrap().insert(key.clone());
            let mut guard = RoomSlotGuard {
                slots: Arc::clone(&engine.room_slots),
                key,
                released: false,
            };
            *engine
                .test_fail_wake_list_comms_turns_remaining
                .lock()
                .unwrap() = 1;
            let outcome = engine
                .release_slot_and_recheck_queued(
                    f.backend.as_ref(),
                    &f.org_id,
                    &f.room_id,
                    &mut guard,
                )
                .await;
            assert!(matches!(outcome, RecheckOutcome::ScheduleRetryWake));
            assert_eq!(engine.active_room_slot_count(), 0);
        }

        // End-to-end check: a transient backend error during `drain_room_turns`'s
        // `release_slot_and_recheck_queued` schedules a bounded retry wake rather than dropping
        // the queued turn, and recovers once the transient error clears and the lease expires.
        *engine
            .test_fail_wake_get_comms_room_remaining
            .lock()
            .unwrap() = 1;
        engine.ensure_room_worker(
            f.owner.clone(),
            f.auth.clone(),
            f.ai_service.clone(),
            f.chat_runtime.clone(),
            f.hosts.clone(),
            f.org_id.clone(),
            f.room_id.clone(),
        );

        let turns = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let turns = f
                    .backend
                    .list_comms_turns(&f.org_id, &f.room_id)
                    .await
                    .unwrap();
                let remote = turns.iter().find(|t| t.id == f.remote_turn_id).unwrap();
                let queued = turns.iter().find(|t| t.id == f.queued_turn_id).unwrap();
                if remote.status == CommsTurnStatus::Failed
                    && !queued.status.is_active()
                    && engine.active_room_slot_count() == 0
                    && engine.pending_lease_wake_count() == 0
                {
                    break turns;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("transient backend error in release_slot_and_recheck_queued must reschedule and recover queued turns");

        assert_eq!(
            turns
                .iter()
                .find(|t| t.id == f.remote_turn_id)
                .unwrap()
                .status,
            CommsTurnStatus::Failed
        );
        assert!(
            !turns
                .iter()
                .find(|t| t.id == f.queued_turn_id)
                .unwrap()
                .status
                .is_active()
        );
    }

    #[tokio::test]
    async fn drain_room_turns_retries_transient_claim_error_and_recovers_queued_turn() {
        let f = setup_wake_test_fixture(false).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_millis(120))
            .with_orphan_running_grace(Duration::ZERO)
            .with_lease_wake_retry_base_delay(Duration::from_millis(15));

        // Simulate 2 transient `claim_next_queued_comms_turn` conflicts (e.g. Postgres row-lock
        // contention) before succeeding.
        *engine.test_fail_claim_next_turn_remaining.lock().unwrap() = 2;

        engine.ensure_room_worker(
            f.owner.clone(),
            f.auth.clone(),
            f.ai_service.clone(),
            f.chat_runtime.clone(),
            f.hosts.clone(),
            f.org_id.clone(),
            f.room_id.clone(),
        );

        let turns = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let turns = f
                    .backend
                    .list_comms_turns(&f.org_id, &f.room_id)
                    .await
                    .unwrap();
                let all_terminal = turns.iter().all(|t| !t.status.is_active());
                if all_terminal
                    && engine.active_room_slot_count() == 0
                    && engine.pending_lease_wake_count() == 0
                {
                    break turns;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect(
            "transient claim_next_queued_comms_turn errors must reschedule and drain queued turns",
        );

        assert_eq!(
            *engine.test_fail_claim_next_turn_remaining.lock().unwrap(),
            0
        );
        assert!(
            engine.test_claim_next_turn_calls.load(Ordering::SeqCst) >= 4,
            "expected 2 failed claims plus successful claims for both turns"
        );
        assert!(turns.iter().all(|t| !t.status.is_active()));
        assert_eq!(engine.active_room_slot_count(), 0);
        assert_eq!(engine.pending_lease_wake_count(), 0);
    }

    #[tokio::test]
    async fn drain_room_turns_stops_cleanly_at_retry_bound_on_persistent_claim_error() {
        let expected_calls = 1 + usize::from(MAX_LEASE_WAKE_RETRIES);
        let f = setup_wake_test_fixture(false).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_millis(100))
            .with_orphan_running_grace(Duration::ZERO)
            .with_lease_wake_retry_base_delay(Duration::from_millis(10));

        // Read checks (`get_comms_room` / `list_comms_turns`) succeed, while every claim write
        // fails persistently. Retries must still terminate cleanly at MAX_LEASE_WAKE_RETRIES.
        *engine.test_fail_claim_next_turn_remaining.lock().unwrap() = 100;

        engine.ensure_room_worker(
            f.owner.clone(),
            f.auth.clone(),
            f.ai_service.clone(),
            f.chat_runtime.clone(),
            f.hosts.clone(),
            f.org_id.clone(),
            f.room_id.clone(),
        );

        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if engine.test_claim_next_turn_calls.load(Ordering::SeqCst) == expected_calls
                    && engine.active_room_slot_count() == 0
                    && engine.pending_lease_wake_count() == 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("persistent claim_next_queued_comms_turn failure must stop after MAX_LEASE_WAKE_RETRIES");

        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            engine.test_claim_next_turn_calls.load(Ordering::SeqCst),
            expected_calls,
            "exhausted claim retries must not ping-pong when wake read checks succeed"
        );
        assert_eq!(engine.active_room_slot_count(), 0);
        assert_eq!(engine.pending_lease_wake_count(), 0);
    }

    #[tokio::test]
    async fn earlier_retry_wake_supersedes_later_pending_lease_wake() {
        let f = setup_wake_test_fixture(false).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_secs(60))
            .with_orphan_running_grace(Duration::ZERO)
            .with_lease_wake_retry_base_delay(Duration::from_millis(50));

        // 1. Register a 60s lease-expiry wake for the room.
        assert!(engine.schedule_lease_expiry_wake(
            f.owner.clone(),
            f.auth.clone(),
            f.ai_service.clone(),
            f.chat_runtime.clone(),
            f.hosts.clone(),
            f.org_id.clone(),
            f.room_id.clone(),
            Duration::from_secs(60),
        ));
        assert_eq!(engine.pending_lease_wake_count(), 1);

        // 2. Schedule a strictly earlier 200ms retry wake for the same room; it must cancel and
        //    supersede the 60s wake while preserving at-most-one pending wake entry.
        let started = std::time::Instant::now();
        assert!(engine.schedule_lease_expiry_wake_attempt(
            f.owner.clone(),
            f.auth.clone(),
            f.ai_service.clone(),
            f.chat_runtime.clone(),
            f.hosts.clone(),
            f.org_id.clone(),
            f.room_id.clone(),
            Duration::from_millis(200),
            1,
            0,
        ));
        assert_eq!(engine.pending_lease_wake_count(), 1);

        // 3. A subsequent later wake must NOT supersede the active 200ms wake.
        assert!(!engine.schedule_lease_expiry_wake(
            f.owner.clone(),
            f.auth.clone(),
            f.ai_service.clone(),
            f.chat_runtime.clone(),
            f.hosts.clone(),
            f.org_id.clone(),
            f.room_id.clone(),
            Duration::from_secs(30),
        ));
        assert_eq!(engine.pending_lease_wake_count(), 1);

        // 4. Yield briefly so the cancelled 60s task drops its RAII guard, and confirm it does
        //    NOT evict the newer 200ms replacement entry.
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            engine.pending_lease_wake_count(),
            1,
            "cancelled superseded wake guard must never evict the replacement wake"
        );

        // 5. Wait for the 200ms wake to fire and drain the queued turns well before 60s.
        let turns = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let turns = f
                    .backend
                    .list_comms_turns(&f.org_id, &f.room_id)
                    .await
                    .unwrap();
                if turns.iter().all(|t| !t.status.is_active())
                    && engine.active_room_slot_count() == 0
                    && engine.pending_lease_wake_count() == 0
                {
                    break turns;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("200ms retry wake must supersede existing 60s lease wake and run promptly");

        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "superseded wake took unexpectedly long: {elapsed:?}"
        );
        assert!(turns.iter().all(|t| !t.status.is_active()));
        // 1 call from the superseding 200ms wake check + 1 call from `release_slot_and_recheck_queued`
        // when the woken worker finishes draining.
        assert_eq!(
            engine.test_wake_get_comms_room_calls.load(Ordering::SeqCst),
            2,
            "expected exactly one wake check plus one worker-exit recheck"
        );
        assert_eq!(engine.pending_lease_wake_count(), 0);
    }

    #[tokio::test]
    async fn superseding_wake_preserves_monotonic_claim_retry_attempt() {
        let f = setup_wake_test_fixture(false).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_secs(60))
            .with_orphan_running_grace(Duration::ZERO)
            .with_lease_wake_retry_base_delay(Duration::from_millis(50));

        // 1. Register a later wake carrying an exhausted claim_retry_attempt.
        assert!(engine.schedule_lease_expiry_wake_attempt(
            f.owner.clone(),
            f.auth.clone(),
            f.ai_service.clone(),
            f.chat_runtime.clone(),
            f.hosts.clone(),
            f.org_id.clone(),
            f.room_id.clone(),
            Duration::from_secs(60),
            0,
            MAX_LEASE_WAKE_RETRIES,
        ));

        // 2. Supersede it with an earlier wake carrying claim_retry_attempt == 0.
        //    The stored claim_retry_attempt must remain monotonic (MAX_LEASE_WAKE_RETRIES).
        *engine.test_fail_claim_next_turn_remaining.lock().unwrap() = 10;
        assert!(engine.schedule_lease_expiry_wake_attempt(
            f.owner.clone(),
            f.auth.clone(),
            f.ai_service.clone(),
            f.chat_runtime.clone(),
            f.hosts.clone(),
            f.org_id.clone(),
            f.room_id.clone(),
            Duration::from_millis(200),
            1,
            0,
        ));
        {
            let wakes = engine.pending_lease_wakes.lock().unwrap();
            let entry = wakes
                .get(&(f.org_id.clone(), f.room_id.clone()))
                .expect("replacement wake must be registered");
            assert_eq!(entry.claim_retry_attempt, MAX_LEASE_WAKE_RETRIES);
        }

        // 3. When the superseding wake fires and fails to claim, it must stop after 1 claim
        //    attempt because claim_retry_attempt was already at MAX_LEASE_WAKE_RETRIES.
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if engine.test_claim_next_turn_calls.load(Ordering::SeqCst) == 1
                    && engine.active_room_slot_count() == 0
                    && engine.pending_lease_wake_count() == 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("superseding wake must fire and stop at preserved claim retry bound");

        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            engine.test_claim_next_turn_calls.load(Ordering::SeqCst),
            1,
            "superseding wake must not reset claim_retry_attempt below the superseded entry"
        );
        assert_eq!(engine.pending_lease_wake_count(), 0);
    }

    #[test]
    fn build_room_turn_prompt_describes_approval_gated_autonomy_and_safe_read_only_inspection() {
        let ai_service = WorkspaceAiService::unconfigured();
        let org_id = OrgId::new("org_prompt_test").unwrap();
        let team_id = TeamId::new("team_prompt_test").unwrap();
        let agent_id = AgentId::new("agent_prompt_1").unwrap();
        let room_id = RoomId::new("room_prompt_1").unwrap();
        let now = Utc::now();

        let team = Team::new(team_id.clone(), org_id.clone(), "Core", "CORE").unwrap();
        let agent = Agent::new(
            agent_id.clone(),
            org_id.clone(),
            team_id,
            "Architect",
            "architect",
            RuntimeKind::Codex,
        )
        .unwrap();
        let room = CommsRoomRecord {
            id: room_id.clone(),
            org_id: org_id.clone(),
            title: "Design Sync".to_string(),
            topic: "API review".to_string(),
            kind: CommsRoomKind::IntraTeam,
            status: CommsRoomStatus::Active,
            pause_reason: None,
            created_by_agent_id: None,
            created_by_owner: true,
            parent_chat_session_id: None,
            product_id: None,
            project_id: None,
            ticket_id: None,
            turn_count: 1,
            turn_limit: DEFAULT_COMMS_ROOM_TURN_LIMIT,
            escalation_card_id: None,
            created_at: now,
            updated_at: now,
            closed_at: None,
        };
        let participants = vec![CommsParticipantRecord {
            room_id,
            agent_id,
            org_id,
            invited_by_agent_id: None,
            invited_by_owner: true,
            joined_at: now,
        }];

        let (workspace_context, _prompt, _history) = build_room_turn_prompt(
            &ai_service,
            &room,
            &agent,
            &participants,
            std::slice::from_ref(&agent),
            &[team],
            &[],
        );

        assert!(
            workspace_context.contains("ApprovalRequired"),
            "workspace context must explicitly state rooms run under ApprovalRequired: {workspace_context}"
        );
        assert!(
            workspace_context.contains("Safe read-only inspection"),
            "workspace context must allow safe read-only inspection: {workspace_context}"
        );
        assert!(
            workspace_context.contains("explicit owner approval"),
            "workspace context must explain mutations require explicit owner approval: {workspace_context}"
        );
        assert!(
            workspace_context.contains("post_room_message"),
            "workspace context must instruct agents to reply with post_room_message: {workspace_context}"
        );
        assert!(
            workspace_context.contains("escalate_to_owner"),
            "workspace context must reference escalate_to_owner: {workspace_context}"
        );
    }

    #[test]
    fn build_silent_empty_turn_error_message_formats_redacts_before_truncate_and_bounds_diagnostics()
     {
        let ai_service = WorkspaceAiService::unconfigured();

        // 1. Failed tool call diagnostic names tool, redacts secrets BEFORE 80-byte summary
        //    truncation (so a token straddling byte 80 cannot leak a partial unredacted prefix).
        let long_prefix = "x".repeat(70);
        let secret_token = "ghp_123456789012345678901234567890123456";
        let tool_msg = build_silent_empty_turn_error_message(
            &ai_service,
            &[json!({
                "tool_name": "run_command",
                "succeeded": false,
                "summary": format!("{long_prefix} {secret_token}"),
            })],
            &["declined_read_only: permission request blocked".to_string()],
        );
        assert!(tool_msg.contains("run_command"));
        assert!(tool_msg.contains("owner approval"));
        assert!(!tool_msg.contains("ghp_12345678"));
        assert!(tool_msg.len() <= 512);

        // 2. Declined approval alone redacts before truncating to 160 bytes.
        let long_decline_prefix = "y".repeat(150);
        let declined_msg = build_silent_empty_turn_error_message(
            &ai_service,
            &[],
            &[format!(
                "declined_read_only: {long_decline_prefix} {secret_token}"
            )],
        );
        assert!(declined_msg.contains("declined_read_only"));
        assert!(declined_msg.contains("owner approval"));
        assert!(!declined_msg.contains("ghp_12345678"));
        assert!(declined_msg.len() <= 512);

        // 3. No failed tools and no declined approvals uses concise fallback message.
        let empty_msg = build_silent_empty_turn_error_message(&ai_service, &[], &[]);
        assert_eq!(empty_msg, "Agent turn ended without posting a response.");
    }

    #[test]
    fn build_room_turn_prompt_encourages_mentioning_peer_on_reply_and_clean_messages() {
        let ai_service = WorkspaceAiService::unconfigured();
        let org_id = OrgId::new("org_prompt_mention").unwrap();
        let team_id = TeamId::new("team_prompt_mention").unwrap();
        let arch_id = AgentId::new("agent_arch").unwrap();
        let lead_id = AgentId::new("agent_lead").unwrap();
        let room_id = RoomId::new("room_prompt_mention").unwrap();
        let now = Utc::now();

        let team = Team::new(team_id.clone(), org_id.clone(), "Core", "CORE").unwrap();
        let arch = Agent::new(
            arch_id.clone(),
            org_id.clone(),
            team_id.clone(),
            "Architect",
            "architect",
            RuntimeKind::Codex,
        )
        .unwrap();
        let lead = Agent::new(
            lead_id.clone(),
            org_id.clone(),
            team_id,
            "Lead Engineer",
            "lead",
            RuntimeKind::Codex,
        )
        .unwrap();
        let room = CommsRoomRecord {
            id: room_id.clone(),
            org_id: org_id.clone(),
            title: "Design Decision".to_string(),
            topic: "Architecture sign-off".to_string(),
            kind: CommsRoomKind::IntraTeam,
            status: CommsRoomStatus::Active,
            pause_reason: None,
            created_by_agent_id: Some(lead_id.clone()),
            created_by_owner: false,
            parent_chat_session_id: None,
            product_id: None,
            project_id: None,
            ticket_id: None,
            turn_count: 1,
            turn_limit: DEFAULT_COMMS_ROOM_TURN_LIMIT,
            escalation_card_id: None,
            created_at: now,
            updated_at: now,
            closed_at: None,
        };
        let participants = vec![
            CommsParticipantRecord {
                room_id: room_id.clone(),
                agent_id: lead_id.clone(),
                org_id: org_id.clone(),
                invited_by_agent_id: None,
                invited_by_owner: false,
                joined_at: now,
            },
            CommsParticipantRecord {
                room_id,
                agent_id: arch_id,
                org_id,
                invited_by_agent_id: Some(lead_id),
                invited_by_owner: false,
                joined_at: now,
            },
        ];

        let (workspace_context, prompt, _history) = build_room_turn_prompt(
            &ai_service,
            &room,
            &arch,
            &participants,
            &[lead, arch.clone()],
            &[team],
            &[],
        );

        assert!(
            workspace_context.contains("ALWAYS include their `agent_id` in `mentioned_agent_ids`"),
            "Rule 2 must instruct agents to mention the peer they are replying to: {workspace_context}"
        );
        assert!(
            workspace_context.contains("address them with `@Name`"),
            "Rule 2 must instruct agents to address peers with @Name: {workspace_context}"
        );
        assert!(
            workspace_context.contains("narration of tool lookups"),
            "Rule 2 must instruct agents not to narrate tool lookups in room messages: {workspace_context}"
        );
        assert!(
            !workspace_context.contains("so the room does not loop"),
            "Rule 2 must not scare agents away from tagging peers back: {workspace_context}"
        );
        assert!(
            prompt.contains("include their `agent_id` in `mentioned_agent_ids`"),
            "Turn prompt must reinforce mentioning the replying peer: {prompt}"
        );
    }

    #[test]
    fn extract_fallback_mentioned_agent_ids_handles_all_routing_and_edge_cases() {
        let org_id = OrgId::new("org_fallback_mentions").unwrap();
        let team_id = TeamId::new("team_fallback_mentions").unwrap();
        let room_id = RoomId::new("room_fallback_mentions").unwrap();
        let now = Utc::now();

        let sender_id = AgentId::new("agent_sender").unwrap();
        let lead_eng_id = AgentId::new("agent_lead_eng").unwrap();
        let lead_id = AgentId::new("agent_lead").unwrap();
        let dup_1_id = AgentId::new("agent_dup_1").unwrap();
        let dup_2_id = AgentId::new("agent_dup_2").unwrap();
        let paused_id = AgentId::new("agent_paused").unwrap();
        let outsider_id = AgentId::new("agent_outsider").unwrap();
        let reviewer_id = AgentId::new("agent_reviewer").unwrap();

        let mk_agent = |id: &AgentId, name: &str, status: AgentStatus| {
            Agent::new(
                id.clone(),
                org_id.clone(),
                team_id.clone(),
                name,
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_status(status)
        };

        let agents = vec![
            mk_agent(&sender_id, "Architect", AgentStatus::Active),
            mk_agent(&lead_eng_id, "Lead Engineer", AgentStatus::Active),
            mk_agent(&lead_id, "Lead", AgentStatus::Active),
            mk_agent(&dup_1_id, "Specialist", AgentStatus::Active),
            mk_agent(&dup_2_id, "specialist", AgentStatus::Active),
            mk_agent(&paused_id, "Paused Agent", AgentStatus::Paused),
            mk_agent(&outsider_id, "Outsider", AgentStatus::Active),
            mk_agent(&reviewer_id, "Reviewer", AgentStatus::Active),
        ];

        let participant_ids = [
            &sender_id,
            &lead_eng_id,
            &lead_id,
            &dup_1_id,
            &dup_2_id,
            &paused_id,
            &reviewer_id,
        ];
        let participants: Vec<CommsParticipantRecord> = participant_ids
            .iter()
            .map(|aid| CommsParticipantRecord {
                room_id: room_id.clone(),
                agent_id: (*aid).clone(),
                org_id: org_id.clone(),
                invited_by_agent_id: None,
                invited_by_owner: true,
                joined_at: now,
            })
            .collect();

        // 1. Bare `@Lead Engineer` matches longest name first (does NOT also match `@Lead`).
        assert_eq!(
            extract_fallback_mentioned_agent_ids(
                "@Lead Engineer, ready for sign-off.",
                &sender_id,
                &participants,
                &agents,
            ),
            vec![lead_eng_id.clone()]
        );

        // 2. Longest-match alongside shorter prefix in first-appearance order.
        assert_eq!(
            extract_fallback_mentioned_agent_ids(
                "Looping in @Lead and @Lead Engineer for review.",
                &sender_id,
                &participants,
                &agents,
            ),
            vec![lead_id.clone(), lead_eng_id.clone()]
        );

        // 3. Case-insensitive bare match & Markdown/opening-punctuation prefixes.
        assert_eq!(
            extract_fallback_mentioned_agent_ids(
                "Thanks (**@lead engineer**), also cc _@reviewer_.",
                &sender_id,
                &participants,
                &agents,
            ),
            vec![lead_eng_id.clone(), reviewer_id.clone()]
        );

        // 4. Qualified `@Name (agent_id)` disambiguates duplicate names; bare duplicate is skipped.
        assert_eq!(
            extract_fallback_mentioned_agent_ids(
                "Ping @Specialist for context, and @Specialist (agent_dup_2) please confirm.",
                &sender_id,
                &participants,
                &agents,
            ),
            vec![dup_2_id.clone()]
        );

        // 5. Qualified mention with mismatched agent_id is ignored rather than misrouted.
        assert_eq!(
            extract_fallback_mentioned_agent_ids(
                "Checking @Lead (agent_reviewer) here.",
                &sender_id,
                &participants,
                &agents,
            ),
            Vec::<AgentId>::new()
        );

        // 6. Emails and identifier-prefixed `@` are ignored, as are non-boundary suffixes.
        assert_eq!(
            extract_fallback_mentioned_agent_ids(
                "Contact foo@lead.com, bar_@lead.com, user1@reviewer.io, or @Leader / @Lead_2 / @Lead_.",
                &sender_id,
                &participants,
                &agents,
            ),
            Vec::<AgentId>::new()
        );

        // 7. Excludes sender self-mentions, paused agents, and non-participants.
        assert_eq!(
            extract_fallback_mentioned_agent_ids(
                "@Architect @Paused Agent @Outsider please check @Lead.",
                &sender_id,
                &participants,
                &agents,
            ),
            vec![lead_id.clone()]
        );

        // 8. Deduplicates preserving first-appearance order and caps at MAX_COMMS_MENTIONS_PER_MESSAGE (3).
        assert_eq!(
            extract_fallback_mentioned_agent_ids(
                "@Reviewer thanks! Also @Reviewer, @Lead Engineer, @Lead, and @Specialist (agent_dup_2).",
                &sender_id,
                &participants,
                &agents,
            ),
            vec![reviewer_id.clone(), lead_eng_id.clone(), lead_id.clone()]
        );

        // 9. Longer excluded names (sender, paused, non-participant) shadow shorter active
        //    participant prefixes (`Lead`), and exact-name collisions with an excluded agent
        //    suppress ambiguous bare mentions while still allowing qualified mentions.
        let sender_lead_eng = AgentId::new("agent_sender_lead_eng").unwrap();
        let paused_lead_ops = AgentId::new("agent_paused_lead_ops").unwrap();
        let outsider_lead_qa = AgentId::new("agent_outsider_lead_qa").unwrap();
        let active_shared = AgentId::new("agent_shared_active").unwrap();
        let paused_shared = AgentId::new("agent_shared_paused").unwrap();
        let overlap_agents = vec![
            mk_agent(&sender_lead_eng, "Lead Engineer", AgentStatus::Active),
            mk_agent(&lead_id, "Lead", AgentStatus::Active),
            mk_agent(&paused_lead_ops, "Lead Ops", AgentStatus::Paused),
            mk_agent(&outsider_lead_qa, "Lead QA", AgentStatus::Active),
            mk_agent(&active_shared, "Shared Name", AgentStatus::Active),
            mk_agent(&paused_shared, "Shared Name", AgentStatus::Paused),
            mk_agent(&reviewer_id, "Reviewer", AgentStatus::Active),
        ];
        let overlap_participants: Vec<CommsParticipantRecord> = [
            &sender_lead_eng,
            &lead_id,
            &paused_lead_ops,
            &active_shared,
            &paused_shared,
            &reviewer_id,
        ]
        .iter()
        .map(|aid| CommsParticipantRecord {
            room_id: room_id.clone(),
            agent_id: (*aid).clone(),
            org_id: org_id.clone(),
            invited_by_agent_id: None,
            invited_by_owner: true,
            joined_at: now,
        })
        .collect();

        // Bare and qualified mentions of longer excluded names must NOT fall through to `@Lead`.
        assert_eq!(
            extract_fallback_mentioned_agent_ids(
                "@Lead Engineer (agent_sender_lead_eng), @Lead Engineer, @Lead Ops, @Lead QA, please sync with @Reviewer.",
                &sender_lead_eng,
                &overlap_participants,
                &overlap_agents,
            ),
            vec![reviewer_id.clone()]
        );

        // Exact-name overlap with a paused agent skips bare `@Shared Name` and qualified paused ID,
        // while still routing qualified `@Shared Name (agent_shared_active)` and distinct `@Lead`.
        assert_eq!(
            extract_fallback_mentioned_agent_ids(
                "Ping @Shared Name and @Shared Name (agent_shared_paused), then @Shared Name (agent_shared_active) and @Lead.",
                &sender_lead_eng,
                &overlap_participants,
                &overlap_agents,
            ),
            vec![active_shared, lead_id]
        );
    }

    #[test]
    fn comms_engine_defaults_match_updated_limits_and_timeout() {
        let engine = CommsRuntimeEngine::new();
        assert_eq!(engine.turn_timeout, Duration::from_secs(300));
        assert_eq!(DEFAULT_ROOM_TURN_TIMEOUT, Duration::from_secs(300));
        assert_eq!(DEFAULT_COMMS_ROOM_TURN_LIMIT, 60);
        assert_eq!(COMMS_ROOM_CONTINUE_TURN_INCREMENT, 20);
        assert_eq!(MAX_COMMS_MENTIONS_PER_MESSAGE, 3);
    }

    #[test]
    fn decision_card_resolution_formatter_handles_all_variants() {
        use dispatch_core::{
            ActionType, DecisionActor, RepoIdentifier, Sha256Digest, TerminalOutcome,
        };

        let org_id = OrgId::new("org_fmt").unwrap();
        let prod_id = ProductId::new("prod_fmt").unwrap();

        let make_record = |card: DecisionCard, meta: Value| DecisionCardRecord {
            card,
            inbox_metadata: meta,
            created_at: Utc::now(),
            resolved_at: Some(Utc::now()),
        };

        // 1. ClarificationQuestion Answered (plain answer)
        let mut c1 = DecisionCard::new(
            DecisionCardId::new("card_fmt_1").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Question",
            DecisionCardKind::ClarificationQuestion {
                question: "Which DB?".into(),
                options: Vec::new(),
            },
        )
        .unwrap();
        c1.answer_clarification("Use Postgres 16", "owner-1")
            .unwrap();
        let msg1 = format_decision_card_resolution_owner_message(&make_record(c1, json!({})))
            .expect("answered message");
        assert_eq!(msg1, "Owner responded to Decision Card:\n\nUse Postgres 16");

        // 2. ClarificationQuestion Answered with selected option + note
        let mut c2 = DecisionCard::new(
            DecisionCardId::new("card_fmt_2").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Option Question",
            DecisionCardKind::ClarificationQuestion {
                question: "Choose rollout".into(),
                options: vec!["Canary".into(), "Blue-green".into()],
            },
        )
        .unwrap();
        c2.answer_clarification("Blue-green — keep rollback scripts", "owner-1")
            .unwrap();
        let msg2 = format_decision_card_resolution_owner_message(&make_record(
            c2,
            json!({
                "resolution_action": "choose_alternative",
                "resolution_selected_option": "Blue-green",
                "resolution_note": "keep rollback scripts"
            }),
        ))
        .expect("option message");
        assert_eq!(
            msg2,
            "Owner responded to Decision Card (selected: Blue-green):\n\nkeep rollback scripts"
        );

        // 3. PlanActionApproval Approved + note
        let mut c3 = DecisionCard::new(
            DecisionCardId::new("card_fmt_3").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Approve plan",
            DecisionCardKind::PlanActionApproval {
                summary: "Open PR".into(),
                action: ActionType::OpenPullRequest,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("example-org/core").unwrap()),
            },
        )
        .unwrap();
        c3.approve_plan_action(Some("Looks good to proceed".into()), "owner-1")
            .unwrap();
        let msg3 = format_decision_card_resolution_owner_message(&make_record(c3, json!({})))
            .expect("approved message");
        assert_eq!(
            msg3,
            "Owner approved Decision Card:\n\nLooks good to proceed"
        );

        // 4. InfraExactPlanApproval ExactPlanApproved
        let sha = Sha256Digest::parse("a".repeat(64)).unwrap();
        let mut c4 = DecisionCard::new(
            DecisionCardId::new("card_fmt_4").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Approve infra",
            DecisionCardKind::InfraExactPlanApproval {
                summary: "Apply change".into(),
                target_environment: dispatch_core::TargetEnvironment::staging(),
                plan_sha256: sha.clone(),
                artifact_ref: None,
            },
        )
        .unwrap();
        c4.approve_infra_exact_plan(sha.clone(), Some("Approved for staging".into()), "owner-1")
            .unwrap();
        let msg4 = format_decision_card_resolution_owner_message(&make_record(c4, json!({})))
            .expect("exact plan message");
        assert!(msg4.contains(sha.as_str()));
        assert!(msg4.contains("Approved for staging"));

        // 5. EscalationHoldResolution EscalationResolved
        let mut c5 = DecisionCard::new(
            DecisionCardId::new("card_fmt_5").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Escalation",
            DecisionCardKind::EscalationHoldResolution {
                execution_id: None,
                reason: "Needs approval".into(),
                is_unknown_outcome_hold: false,
            },
        )
        .unwrap();
        c5.resolve_escalation("Continue with guardrails", "owner-1")
            .unwrap();
        let msg5 = format_decision_card_resolution_owner_message(&make_record(c5, json!({})))
            .expect("escalation resolved message");
        assert_eq!(
            msg5,
            "Owner resolved Decision Card escalation:\n\nContinue with guardrails"
        );

        // 6. EscalationHoldResolution HoldReconciled
        let mut c6 = DecisionCard::new(
            DecisionCardId::new("card_fmt_6").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Hold",
            DecisionCardKind::EscalationHoldResolution {
                execution_id: Some(dispatch_core::ExecutionId::new("exec_fmt_1").unwrap()),
                reason: "Unknown state".into(),
                is_unknown_outcome_hold: true,
            },
        )
        .unwrap();
        c6.reconcile_unknown_hold(
            TerminalOutcome::Completed,
            "Verified applied cleanly",
            "owner-1",
        )
        .unwrap();
        let msg6 = format_decision_card_resolution_owner_message(&make_record(c6, json!({})))
            .expect("hold reconciled message");
        assert_eq!(
            msg6,
            "Owner reconciled Decision Card hold (completed):\n\nVerified applied cleanly"
        );

        // 7. Rejected
        let mut c7 = DecisionCard::new(
            DecisionCardId::new("card_fmt_7").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Reject me",
            DecisionCardKind::EscalationHoldResolution {
                execution_id: None,
                reason: "Risky change".into(),
                is_unknown_outcome_hold: false,
            },
        )
        .unwrap();
        c7.reject("Defer until next milestone", "owner-1").unwrap();
        let msg7 = format_decision_card_resolution_owner_message(&make_record(c7, json!({})))
            .expect("rejected message");
        assert_eq!(
            msg7,
            "Owner rejected Decision Card:\n\nDefer until next milestone"
        );

        // 8. Superseded and Expired return None (do not auto-resume as owner input)
        let mut c8 = DecisionCard::new(
            DecisionCardId::new("card_fmt_8").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Superseded",
            DecisionCardKind::ClarificationQuestion {
                question: "Old?".into(),
                options: Vec::new(),
            },
        )
        .unwrap();
        c8.supersede("Replaced", DecisionActor::operator("owner-1").unwrap())
            .unwrap();
        assert!(
            format_decision_card_resolution_owner_message(&make_record(c8, json!({}))).is_none()
        );

        let mut c9 = DecisionCard::new(
            DecisionCardId::new("card_fmt_9").unwrap(),
            org_id,
            prod_id,
            "Expired",
            DecisionCardKind::ClarificationQuestion {
                question: "Old?".into(),
                options: Vec::new(),
            },
        )
        .unwrap();
        c9.expire().unwrap();
        assert!(
            format_decision_card_resolution_owner_message(&make_record(c9, json!({}))).is_none()
        );
    }

    #[test]
    fn classify_delivery_error_distinguishes_clean_skips_from_blocking_conflicts() {
        use super::super::backend::{COMMS_ERR_MAX_TURN_LIMIT_REACHED, COMMS_ERR_ROOM_NOT_ACTIVE};

        assert!(matches!(
            classify_delivery_error(OwnerError::NotFound("comms room not found")),
            DeliveryAttemptOutcome::CleanSkip(_)
        ));
        assert!(matches!(
            classify_delivery_error(OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED)),
            DeliveryAttemptOutcome::CleanSkip(_)
        ));
        assert!(matches!(
            classify_delivery_error(OwnerError::Conflict(COMMS_ERR_ESCALATION_CARD_MISMATCH)),
            DeliveryAttemptOutcome::CleanSkip(_)
        ));
        assert!(matches!(
            classify_delivery_error(OwnerError::Conflict(COMMS_ERR_MAX_TURN_LIMIT_REACHED)),
            DeliveryAttemptOutcome::DeliveryBlocked(_)
        ));
        assert!(matches!(
            classify_delivery_error(OwnerError::Conflict(COMMS_ERR_ROOM_NOT_ACTIVE)),
            DeliveryAttemptOutcome::DeliveryBlocked(_)
        ));
        assert!(matches!(
            classify_delivery_error(OwnerError::Conflict(OWNER_ERR_TRANSIENT_DB_CONFLICT)),
            DeliveryAttemptOutcome::RetryableError(OwnerError::Conflict(msg))
                if msg == OWNER_ERR_TRANSIENT_DB_CONFLICT
        ));
        assert!(matches!(
            classify_delivery_error(OwnerError::Conflict("unexpected conflict")),
            DeliveryAttemptOutcome::DeliveryBlocked(_)
        ));
        assert!(matches!(
            classify_delivery_error(OwnerError::Internal),
            DeliveryAttemptOutcome::RetryableError(OwnerError::Internal)
        ));
        assert!(matches!(
            classify_delivery_error(OwnerError::ServiceUnavailable("busy")),
            DeliveryAttemptOutcome::RetryableError(OwnerError::ServiceUnavailable(_))
        ));
    }

    #[tokio::test]
    async fn idempotent_retry_reconciles_missing_delivery_events_without_duplicating() {
        let fixture = setup_wake_test_fixture(false).await;
        let engine = CommsRuntimeEngine::new();
        let prod_id = ProductId::new("prod_reconcile_events").unwrap();
        fixture
            .backend
            .seed_product(
                dispatch_core::Product::new(
                    prod_id.clone(),
                    fixture.org_id.clone(),
                    "Reconcile Product",
                    "reconcile-product",
                    "Test product",
                    dispatch_core::ProductStatus::Active,
                )
                .unwrap(),
            )
            .await;
        let card_id = DecisionCardId::new("card_reconcile_01").unwrap();

        let mut card = DecisionCard::new(
            card_id.clone(),
            fixture.org_id.clone(),
            prod_id,
            "Need confirmation",
            DecisionCardKind::ClarificationQuestion {
                question: "Proceed?".into(),
                options: Vec::new(),
            },
        )
        .unwrap();
        card.answer_clarification("Yes, proceed.", "owner-1")
            .unwrap();

        // Escalate the room and emit its `room_escalated` event.
        fixture
            .backend
            .escalate_comms_room(&EscalateCommsRoomInput {
                org_id: fixture.org_id.clone(),
                room_id: fixture.room_id.clone(),
                pause_reason: "Waiting on owner".to_string(),
                decision_card: Some(card.clone()),
                inbox_metadata: json!({
                    "source": "agent_comms_room",
                    "comms_room_id": fixture.room_id,
                }),
            })
            .await
            .unwrap();
        fixture
            .backend
            .append_comms_event(&AppendCommsEventInput {
                org_id: fixture.org_id.clone(),
                room_id: fixture.room_id.clone(),
                turn_id: None,
                event_type: "room_escalated".to_string(),
                payload_json: json!({
                    "room_id": fixture.room_id,
                    "escalation_card_id": card_id,
                }),
            })
            .await
            .unwrap();

        // Attempt 1 commits the message, resumes the room, AND atomically persists `room_resumed`
        // and `message_posted` inside the same transaction/lock.
        let msg_id = RoomMessageId::new("rmsg_reconcile_ack_drop").unwrap();
        let persisted = fixture
            .backend
            .append_comms_message_and_enqueue_turns(
                &AppendCommsMessageInput {
                    id: msg_id.clone(),
                    org_id: fixture.org_id.clone(),
                    room_id: fixture.room_id.clone(),
                    sender_kind: CommsMessageSenderKind::Owner,
                    sender_agent_id: None,
                    turn_id: None,
                    content: "Owner responded: Yes, proceed.".to_string(),
                    mentioned_agent_ids: Vec::new(),
                    model: None,
                    tool_summary_json: None,
                    resume_from_owner_input: true,
                    expected_escalation_card_id: Some(card_id.clone()),
                    require_no_escalation_card: false,
                    allow_non_active_for_close: false,
                    delivery_events: vec![
                        CommsRoomEventSeed::RoomResumed {
                            resumed_by: "decision_card_resolved".to_string(),
                            decision_card_id: card_id.clone(),
                        },
                        CommsRoomEventSeed::MessagePosted {
                            sender_name: Some("Owner".to_string()),
                        },
                    ],
                },
                &[],
            )
            .await
            .unwrap();
        assert!(!persisted.already_existed);
        assert!(persisted.resumed_from_owner_input);
        assert_eq!(
            persisted.persisted_events.len(),
            2,
            "atomic append must persist room_resumed and message_posted together"
        );
        assert_eq!(persisted.persisted_events[0].event_type, "room_resumed");
        assert_eq!(persisted.persisted_events[1].event_type, "message_posted");

        let record = DecisionCardRecord {
            card,
            inbox_metadata: json!({
                "source": "agent_comms_room",
                "comms_room_id": fixture.room_id,
            }),
            created_at: Utc::now(),
            resolved_at: Some(Utc::now()),
        };

        // Retry 1: hits `already_existed == true` and reconciles missing `room_resumed` and
        // `message_posted` events.
        let outcome_1 = engine
            .try_deliver_decision_card_resolution(
                &fixture.owner,
                &fixture.auth,
                &fixture.ai_service,
                &fixture.chat_runtime,
                &fixture.hosts,
                &record,
                &fixture.org_id,
                &fixture.room_id,
                &msg_id,
                "Owner responded: Yes, proceed.",
            )
            .await;
        assert!(matches!(outcome_1, DeliveryAttemptOutcome::Delivered));

        let events_after_1 = fixture
            .backend
            .list_comms_events(&fixture.org_id, &fixture.room_id, 0)
            .await
            .unwrap();
        let resumed_count_1 = events_after_1
            .iter()
            .filter(|ev| ev.event_type == "room_resumed")
            .count();
        let posted_count_1 = events_after_1
            .iter()
            .filter(|ev| {
                ev.event_type == "message_posted"
                    && ev
                        .payload_json
                        .get("message")
                        .and_then(|m| m.get("id"))
                        .and_then(Value::as_str)
                        == Some(msg_id.as_str())
            })
            .count();
        assert_eq!(
            resumed_count_1, 1,
            "missing room_resumed event must be reconciled once"
        );
        assert_eq!(
            posted_count_1, 1,
            "missing message_posted event must be reconciled once"
        );

        // Retry 2: both events already exist, so no duplicates are emitted.
        let outcome_2 = engine
            .try_deliver_decision_card_resolution(
                &fixture.owner,
                &fixture.auth,
                &fixture.ai_service,
                &fixture.chat_runtime,
                &fixture.hosts,
                &record,
                &fixture.org_id,
                &fixture.room_id,
                &msg_id,
                "Owner responded: Yes, proceed.",
            )
            .await;
        assert!(matches!(outcome_2, DeliveryAttemptOutcome::Delivered));

        let events_after_2 = fixture
            .backend
            .list_comms_events(&fixture.org_id, &fixture.room_id, 0)
            .await
            .unwrap();
        assert_eq!(
            events_after_2
                .iter()
                .filter(|ev| ev.event_type == "room_resumed")
                .count(),
            1,
            "subsequent retry must not duplicate room_resumed"
        );
        assert_eq!(
            events_after_2
                .iter()
                .filter(|ev| {
                    ev.event_type == "message_posted"
                        && ev
                            .payload_json
                            .get("message")
                            .and_then(|m| m.get("id"))
                            .and_then(Value::as_str)
                            == Some(msg_id.as_str())
                })
                .count(),
            1,
            "subsequent retry must not duplicate message_posted"
        );
    }

    #[test]
    fn extract_comms_approval_decision_uses_positive_allowlist() {
        use dispatch_core::{
            ActionType, DecisionActor, RepoIdentifier, Sha256Digest, TerminalOutcome,
        };

        let org_id = OrgId::new("org_allowlist").unwrap();
        let prod_id = ProductId::new("prod_allowlist").unwrap();
        let make_rec = |card: DecisionCard, meta: Value| DecisionCardRecord {
            card,
            inbox_metadata: meta,
            created_at: Utc::now(),
            resolved_at: Some(Utc::now()),
        };

        // 1. Approved -> Approved
        let mut c_approved = DecisionCard::new(
            DecisionCardId::new("card_al_1").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Approve",
            DecisionCardKind::PlanActionApproval {
                summary: "Open PR".into(),
                action: ActionType::OpenPullRequest,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        c_approved.approve_plan_action(None, "owner-1").unwrap();
        let (dec, approved, _, _) =
            extract_comms_approval_decision_from_card(&make_rec(c_approved, json!({}))).unwrap();
        assert!(approved && dec.is_approved());

        // 2. ExactPlanApproved -> Approved
        let sha = Sha256Digest::parse("b".repeat(64)).unwrap();
        let mut c_exact = DecisionCard::new(
            DecisionCardId::new("card_al_2").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Exact",
            DecisionCardKind::InfraExactPlanApproval {
                summary: "Apply".into(),
                target_environment: dispatch_core::TargetEnvironment::staging(),
                plan_sha256: sha.clone(),
                artifact_ref: None,
            },
        )
        .unwrap();
        c_exact
            .approve_infra_exact_plan(sha, None, "owner-1")
            .unwrap();
        let (dec, approved, _, _) =
            extract_comms_approval_decision_from_card(&make_rec(c_exact, json!({}))).unwrap();
        assert!(approved && dec.is_approved());

        // 3. Answered with explicit `resolution_action: "accept"` -> Approved
        let mut c_ans_accept = DecisionCard::new(
            DecisionCardId::new("card_al_3").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Clarify",
            DecisionCardKind::ClarificationQuestion {
                question: "Proceed?".into(),
                options: vec!["Approve action".into(), "Reject action".into()],
            },
        )
        .unwrap();
        c_ans_accept
            .answer_clarification("Approve action", "owner-1")
            .unwrap();
        let (dec, approved, _, _) = extract_comms_approval_decision_from_card(&make_rec(
            c_ans_accept.clone(),
            json!({ "resolution_action": "accept" }),
        ))
        .unwrap();
        assert!(approved && dec.is_approved());

        // 4. Answered with selected option explicitly mapped to "approve" in option_outcomes -> Approved
        let (dec, approved, _, _) = extract_comms_approval_decision_from_card(&make_rec(
            c_ans_accept.clone(),
            json!({
                "resolution_action": "choose_alternative",
                "resolution_selected_option": "Approve action",
                "option_outcomes": { "Approve action": "approve", "Reject action": "reject" }
            }),
        ))
        .unwrap();
        assert!(approved && dec.is_approved());

        // 5. Answered with missing metadata / unmapped option / request_changes / reject option -> Rejected
        for bad_meta in [
            json!({}),
            json!({ "resolution_action": "request_changes" }),
            json!({
                "resolution_action": "choose_alternative",
                "resolution_selected_option": "Reject action",
                "option_outcomes": { "Approve action": "approve", "Reject action": "reject" }
            }),
            json!({
                "resolution_action": "choose_alternative",
                "resolution_selected_option": "Defer",
                "option_outcomes": { "Approve action": "approve" }
            }),
            json!({
                "resolution_action": "accept",
                "resolution_selected_option": "Reject action",
                "option_outcomes": { "Reject action": "reject" }
            }),
        ] {
            let (dec, approved, _, _) = extract_comms_approval_decision_from_card(&make_rec(
                c_ans_accept.clone(),
                bad_meta.clone(),
            ))
            .unwrap();
            assert!(
                !approved && !dec.is_approved(),
                "Answered card with metadata {bad_meta} must be rejected under positive allowlist"
            );
        }

        // 6. EscalationResolved -> Rejected
        let mut c_esc = DecisionCard::new(
            DecisionCardId::new("card_al_6").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Esc",
            DecisionCardKind::EscalationHoldResolution {
                execution_id: None,
                reason: "Blocked".into(),
                is_unknown_outcome_hold: false,
            },
        )
        .unwrap();
        c_esc.resolve_escalation("Handled", "owner-1").unwrap();
        let (dec, approved, _, _) =
            extract_comms_approval_decision_from_card(&make_rec(c_esc, json!({}))).unwrap();
        assert!(!approved && !dec.is_approved());

        // 7. HoldReconciled -> Rejected
        let mut c_hold = DecisionCard::new(
            DecisionCardId::new("card_al_7").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Hold",
            DecisionCardKind::EscalationHoldResolution {
                execution_id: Some(dispatch_core::ExecutionId::new("exec_al_1").unwrap()),
                reason: "Unknown".into(),
                is_unknown_outcome_hold: true,
            },
        )
        .unwrap();
        c_hold
            .reconcile_unknown_hold(TerminalOutcome::Completed, "Checked", "owner-1")
            .unwrap();
        let (dec, approved, _, _) =
            extract_comms_approval_decision_from_card(&make_rec(c_hold, json!({}))).unwrap();
        assert!(!approved && !dec.is_approved());

        // 8. Rejected / Superseded / Expired -> Rejected
        let mut c_rej = DecisionCard::new(
            DecisionCardId::new("card_al_8").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Rej",
            DecisionCardKind::EscalationHoldResolution {
                execution_id: None,
                reason: "No".into(),
                is_unknown_outcome_hold: false,
            },
        )
        .unwrap();
        c_rej.reject("Declined", "owner-1").unwrap();
        let (dec, approved, _, _) =
            extract_comms_approval_decision_from_card(&make_rec(c_rej, json!({}))).unwrap();
        assert!(!approved && !dec.is_approved());

        let mut c_sup = DecisionCard::new(
            DecisionCardId::new("card_al_9").unwrap(),
            org_id.clone(),
            prod_id.clone(),
            "Sup",
            DecisionCardKind::ClarificationQuestion {
                question: "Old?".into(),
                options: Vec::new(),
            },
        )
        .unwrap();
        c_sup
            .supersede("Replaced", DecisionActor::operator("owner-1").unwrap())
            .unwrap();
        let (dec, approved, _, _) =
            extract_comms_approval_decision_from_card(&make_rec(c_sup, json!({}))).unwrap();
        assert!(!approved && !dec.is_approved());

        let mut c_exp = DecisionCard::new(
            DecisionCardId::new("card_al_10").unwrap(),
            org_id,
            prod_id,
            "Exp",
            DecisionCardKind::ClarificationQuestion {
                question: "Old?".into(),
                options: Vec::new(),
            },
        )
        .unwrap();
        c_exp.expire().unwrap();
        let (dec, approved, _, _) =
            extract_comms_approval_decision_from_card(&make_rec(c_exp, json!({}))).unwrap();
        assert!(!approved && !dec.is_approved());
    }

    #[tokio::test]
    async fn prepare_comms_approval_card_returns_none_for_org_wide_room_even_with_active_product() {
        let fixture = setup_wake_test_fixture(false).await;
        let prod_id = ProductId::new("prod_unrelated").unwrap();
        fixture
            .backend
            .seed_product(
                dispatch_core::Product::new(
                    prod_id.clone(),
                    fixture.org_id.clone(),
                    "Unrelated Product",
                    "unrelated-product",
                    "Active product in org",
                    dispatch_core::ProductStatus::Active,
                )
                .unwrap(),
            )
            .await;

        let org_wide_room = fixture
            .backend
            .get_comms_room(&fixture.org_id, &fixture.room_id)
            .await
            .unwrap()
            .expect("room exists");
        assert!(org_wide_room.product_id.is_none());
        assert!(org_wide_room.project_id.is_none());
        assert!(org_wide_room.ticket_id.is_none());

        let turn_id = RoomTurnId::new("rturn_org_wide_1").unwrap();
        let agent_id = AgentId::new("agent_org_wide_1").unwrap();
        let prepared = prepare_comms_approval_card(
            fixture.backend.as_ref(),
            &fixture.org_id,
            &org_wide_room,
            &turn_id,
            &agent_id,
            ActionType::RunTests,
            "Run workspace tests",
            None,
        )
        .await;
        assert!(
            prepared.is_none(),
            "org-wide room without product_id/project_id/ticket_id must NOT attach to an arbitrary product"
        );

        // When product_id IS explicitly set, card preparation succeeds.
        let mut scoped_room = org_wide_room;
        scoped_room.product_id = Some(prod_id);
        let prepared_scoped = prepare_comms_approval_card(
            fixture.backend.as_ref(),
            &fixture.org_id,
            &scoped_room,
            &turn_id,
            &agent_id,
            ActionType::RunTests,
            "Run workspace tests",
            None,
        )
        .await;
        assert!(
            prepared_scoped.is_some(),
            "product-scoped room must prepare an Inbox-backed approval card"
        );
    }

    #[tokio::test]
    async fn lease_extension_and_scoped_turn_interrupt_prevent_stale_heartbeat_crosstalk() {
        let fixture = setup_wake_test_fixture(false).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_secs(300))
            .with_orphan_running_grace(Duration::from_secs(60))
            .with_approval_timeout(Duration::from_secs(10));
        let room = fixture
            .backend
            .get_comms_room(&fixture.org_id, &fixture.room_id)
            .await
            .unwrap()
            .expect("room exists");
        let turn_1 = RoomTurnId::new("rturn_stale_hb_1").unwrap();
        let turn_2 = RoomTurnId::new("rturn_active_hb_2").unwrap();

        let agent_id = AgentId::new("agent_stale_hb_1").unwrap();

        // Finding 7: `lease_extension_chrono()` must at least cover `lease_duration + heartbeat_interval`
        // even when `approval_timeout` is shorter than `lease_duration`.
        let bridge = CommsRoomApprovalBridge {
            engine: engine.clone(),
            backend: Arc::clone(&fixture.backend) as Arc<dyn OwnerBackend>,
            auth: fixture.auth.clone(),
            ai_service: fixture.ai_service.clone(),
            org_id: fixture.org_id.clone(),
            room,
            turn_id: turn_1.clone(),
            target_agent_id: agent_id,
            approval_timeout: Some(Duration::from_secs(10)),
            interrupt_flag: Arc::new(AtomicBool::new(false)),
            interrupt_reason: Arc::new(StdMutex::new(None)),
            token_id_slot: Arc::new(StdMutex::new(None)),
        };
        let expected_ext = ChronoDuration::from_std(
            engine
                .lease_duration()
                .saturating_add(ROOM_APPROVAL_LEASE_HEARTBEAT_INTERVAL),
        )
        .unwrap();
        assert_eq!(bridge.lease_extension_chrono(), expected_ext);

        // Indefinite approval waits (`approval_timeout: None`) must keep lease extensions bounded
        // cleanly to `lease_duration + heartbeat_interval` rather than inflating DB lease expiry.
        let indefinite_bridge = CommsRoomApprovalBridge {
            approval_timeout: None,
            ..bridge
        };
        assert_eq!(indefinite_bridge.lease_extension_chrono(), expected_ext);

        // Finding 6: register active turn `T2`, then invoke scoped interrupt for stale `T1`.
        // `T2` MUST NOT be interrupted!
        let t2_flag = Arc::new(AtomicBool::new(false));
        let t2_ctrl = ActiveRoomTurnControl {
            turn_id: turn_2.clone(),
            interrupt_flag: Arc::clone(&t2_flag),
            interrupt_reason: Arc::new(StdMutex::new(None)),
            cancel_notify: Arc::new(Notify::new()),
            wait_notify: Arc::new(Notify::new()),
            token_id: Arc::new(StdMutex::new(None)),
            auth: fixture.auth.clone(),
            provider: None,
            backend: Arc::clone(&fixture.backend) as Arc<dyn OwnerBackend>,
            ai_service: fixture.ai_service.clone(),
            performed_room_action: Arc::new(AtomicBool::new(false)),
        };
        engine
            .active_turns
            .lock()
            .unwrap()
            .insert((fixture.org_id.clone(), fixture.room_id.clone()), t2_ctrl);

        let interrupted_t1 = engine
            .interrupt_room_turn_if_active_turn_matches(
                &fixture.org_id,
                &fixture.room_id,
                &turn_1,
                "stale T1 lease lost",
            )
            .await;
        assert!(
            !interrupted_t1,
            "stale T1 heartbeat must NOT interrupt active turn T2"
        );
        assert!(
            !t2_flag.load(Ordering::SeqCst),
            "T2 interrupt_flag must remain false"
        );

        let interrupted_t2 = engine
            .interrupt_room_turn_if_active_turn_matches(
                &fixture.org_id,
                &fixture.room_id,
                &turn_2,
                "T2 lease lost",
            )
            .await;
        assert!(interrupted_t2, "matching turn ID T2 MUST be interrupted");
        assert!(t2_flag.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn round2_lease_lost_approval_resolution_never_delivers_approved_or_emits_approved_true()
    {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_secs(120))
            .with_approval_timeout(Duration::from_secs(30));

        // Mark the claimed turn as `Failed` in storage so `renew_comms_turn_lease` returns `Ok(false)`.
        f.backend
            .complete_comms_turn(&CompleteCommsTurnInput {
                org_id: f.org_id.clone(),
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                status: CommsTurnStatus::Failed,
                error_message: Some("simulated lease takeover".to_string()),
            })
            .await
            .unwrap();

        let agent_a = AgentId::new("agent_wake_a").unwrap();
        let room = f
            .backend
            .get_comms_room(&f.org_id, &f.room_id)
            .await
            .unwrap()
            .expect("room exists");

        // 1. Register an active turn control + pending room-scoped approval for `remote_turn_id`.
        let t_flag = Arc::new(AtomicBool::new(false));
        engine.active_turns.lock().unwrap().insert(
            (f.org_id.clone(), f.room_id.clone()),
            ActiveRoomTurnControl {
                turn_id: f.remote_turn_id.clone(),
                interrupt_flag: Arc::clone(&t_flag),
                interrupt_reason: Arc::new(StdMutex::new(None)),
                cancel_notify: Arc::new(Notify::new()),
                wait_notify: Arc::new(Notify::new()),
                token_id: Arc::new(StdMutex::new(None)),
                auth: f.auth.clone(),
                provider: None,
                backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
                ai_service: f.ai_service.clone(),
                performed_room_action: Arc::new(AtomicBool::new(false)),
            },
        );
        let room_card_id = DecisionCardId::new("card_r2_room_lease_lost").unwrap();
        let (room_tx, mut room_rx) = oneshot::channel::<ChatApprovalDecision>();
        engine.pending_room_approvals.lock().unwrap().insert(
            (f.org_id.clone(), f.room_id.clone(), room_card_id.clone()),
            PendingRoomApprovalEntry {
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a.clone(),
                created_at: std::time::Instant::now(),
                waiter_claimed_by_owner: false,
                dropped: false,
                state: RoomApprovalState::Pending { tx: room_tx },
            },
        );

        let principal = OwnerPrincipal {
            session_id: "sess_owner_r2".to_string(),
            subject: "owner-r2".to_string(),
            email: Some("owner@example.com".to_string()),
            name: Some("Owner".to_string()),
            kind: crate::auth::SessionKind::WebCookie,
            expires_at: Utc::now() + ChronoDuration::hours(1),
        };

        // Resolving room-scoped approval after lease loss must return Conflict (no deadlock!)
        // and must NOT deliver `Approved` or emit `approved: true`.
        let resolve_res = tokio::time::timeout(
            Duration::from_secs(3),
            engine.resolve_room_approval(
                &f.owner,
                &f.auth,
                &f.ai_service,
                &f.chat_runtime,
                &f.hosts,
                &principal,
                Some(f.org_id.as_str()),
                &f.room_id,
                &room_card_id,
                ResolveCommsApprovalRequest {
                    approve: true,
                    note: None,
                },
            ),
        )
        .await
        .expect("resolve_room_approval must NOT deadlock on lease loss");
        assert!(
            matches!(resolve_res, Err(OwnerError::Conflict(_))),
            "resolve_room_approval must return Conflict when lease is lost, got: {resolve_res:?}"
        );
        assert!(
            t_flag.load(Ordering::SeqCst),
            "active turn must be interrupted on lease loss"
        );
        assert!(
            !matches!(
                room_rx.try_recv(),
                Ok(ChatApprovalDecision::Approved { .. })
            ),
            "room approval waiter must NEVER receive Approved after lease loss"
        );

        // 2. Test inbox-backed `handle_comms_approval_card_resolved` when lease is lost.
        let prod_id = ProductId::new("prod_r2_lease").unwrap();
        let inbox_card_id = DecisionCardId::new("card_r2_inbox_lease_lost").unwrap();
        let mut inbox_card = DecisionCard::new(
            inbox_card_id.clone(),
            f.org_id.clone(),
            prod_id,
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        inbox_card.approve_plan_action(None, "owner-r2").unwrap();
        let now = Utc::now();
        let inbox_record = DecisionCardRecord {
            card: inbox_card,
            created_at: now,
            resolved_at: Some(now),
            inbox_metadata: json!({
                "comms_approval": true,
                "comms_room_id": f.room_id.as_str(),
                "comms_turn_id": f.remote_turn_id.as_str(),
                "comms_agent_id": agent_a.as_str(),
                "resolution_action": "accept",
            }),
        };
        let (inbox_tx, mut inbox_rx) = oneshot::channel::<ChatApprovalDecision>();
        engine.pending_inbox_approvals.lock().unwrap().insert(
            (f.org_id.clone(), inbox_card_id.clone()),
            PendingInboxApprovalEntry {
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a.clone(),
                tx: inbox_tx,
            },
        );
        let outcome = engine
            .handle_comms_approval_card_resolved(&f.owner, &inbox_record)
            .await;
        assert_eq!(
            outcome,
            CommsApprovalDeliveryOutcome::TurnInactive,
            "handle_comms_approval_card_resolved must return TurnInactive when lease is lost"
        );
        assert!(
            !matches!(
                inbox_rx.try_recv(),
                Ok(ChatApprovalDecision::Approved { .. })
            ),
            "inbox approval waiter must NEVER receive Approved after lease loss"
        );

        // 3. Test `CommsRoomApprovalBridge::on_approval_wait_finished` returns false on lease loss.
        let bridge = CommsRoomApprovalBridge {
            engine: engine.clone(),
            backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
            auth: f.auth.clone(),
            ai_service: f.ai_service.clone(),
            org_id: f.org_id.clone(),
            room,
            turn_id: f.remote_turn_id.clone(),
            target_agent_id: agent_a,
            approval_timeout: Some(Duration::from_secs(10)),
            interrupt_flag: Arc::new(AtomicBool::new(false)),
            interrupt_reason: Arc::new(StdMutex::new(None)),
            token_id_slot: Arc::new(StdMutex::new(None)),
        };
        assert!(
            !bridge.on_approval_wait_finished().await,
            "on_approval_wait_finished must return false when renew_comms_turn_lease returns Ok(false)"
        );

        // Verify NO `approval_resolved` event in the room has `approved: true`.
        let events = f
            .backend
            .list_comms_events_filtered(&f.org_id, &f.room_id, 0, true, 100)
            .await
            .unwrap();
        assert!(
            !events.iter().any(|ev| {
                ev.event_type == "approval_resolved"
                    && ev.payload_json.get("approved").and_then(Value::as_bool) == Some(true)
            }),
            "no approval_resolved event may emit approved: true after turn lease loss: {events:?}"
        );
    }

    #[tokio::test]
    async fn renew_comms_turn_lease_and_approval_resolution_fail_closed_when_room_paused_or_closed()
    {
        for target_status in [CommsRoomStatus::Paused, CommsRoomStatus::Closed] {
            let f = setup_wake_test_fixture(true).await;
            let engine = CommsRuntimeEngine::new()
                .with_turn_timeout(Duration::from_secs(120))
                .with_approval_timeout(Duration::from_secs(30));

            // Confirm lease renewal succeeds while the parent room is active and the turn is running.
            let renewed_active = f
                .backend
                .renew_comms_turn_lease(
                    &f.org_id,
                    &f.room_id,
                    &f.remote_turn_id,
                    ChronoDuration::seconds(30),
                )
                .await
                .unwrap();
            assert!(
                renewed_active,
                "renew_comms_turn_lease must succeed while room is active"
            );

            // Simulate another replica pausing or closing the parent room while the turn is still running.
            f.backend
                .pause_comms_room(
                    &f.org_id,
                    &f.room_id,
                    target_status,
                    "cross-replica room status transition",
                    None,
                )
                .await
                .unwrap()
                .expect("room exists");

            let renewed_after = f
                .backend
                .renew_comms_turn_lease(
                    &f.org_id,
                    &f.room_id,
                    &f.remote_turn_id,
                    ChronoDuration::seconds(60),
                )
                .await
                .unwrap();
            assert!(
                !renewed_after,
                "renew_comms_turn_lease must return Ok(false) once parent room is {target_status:?}"
            );

            let agent_a = AgentId::new("agent_wake_a").unwrap();
            let room = f
                .backend
                .get_comms_room(&f.org_id, &f.room_id)
                .await
                .unwrap()
                .expect("room exists");

            let t_flag = Arc::new(AtomicBool::new(false));
            engine.active_turns.lock().unwrap().insert(
                (f.org_id.clone(), f.room_id.clone()),
                ActiveRoomTurnControl {
                    turn_id: f.remote_turn_id.clone(),
                    interrupt_flag: Arc::clone(&t_flag),
                    interrupt_reason: Arc::new(StdMutex::new(None)),
                    cancel_notify: Arc::new(Notify::new()),
                    wait_notify: Arc::new(Notify::new()),
                    token_id: Arc::new(StdMutex::new(None)),
                    auth: f.auth.clone(),
                    provider: None,
                    backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
                    ai_service: f.ai_service.clone(),
                    performed_room_action: Arc::new(AtomicBool::new(false)),
                },
            );

            let room_card_id = DecisionCardId::new("card_room_non_active_guard").unwrap();
            let (room_tx, mut room_rx) = oneshot::channel::<ChatApprovalDecision>();
            engine.pending_room_approvals.lock().unwrap().insert(
                (f.org_id.clone(), f.room_id.clone(), room_card_id.clone()),
                PendingRoomApprovalEntry {
                    turn_id: f.remote_turn_id.clone(),
                    target_agent_id: agent_a.clone(),
                    created_at: std::time::Instant::now(),
                    waiter_claimed_by_owner: false,
                    dropped: false,
                    state: RoomApprovalState::Pending { tx: room_tx },
                },
            );

            let principal = OwnerPrincipal {
                session_id: "sess_owner_room_guard".to_string(),
                subject: "owner-room-guard".to_string(),
                email: Some("owner@example.com".to_string()),
                name: Some("Owner".to_string()),
                kind: crate::auth::SessionKind::WebCookie,
                expires_at: Utc::now() + ChronoDuration::hours(1),
            };

            let resolve_res = engine
                .resolve_room_approval(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    &principal,
                    Some(f.org_id.as_str()),
                    &f.room_id,
                    &room_card_id,
                    ResolveCommsApprovalRequest {
                        approve: true,
                        note: None,
                    },
                )
                .await;
            assert!(
                matches!(resolve_res, Err(OwnerError::Conflict(_))),
                "resolve_room_approval must fail closed with Conflict when room is {target_status:?}, got: {resolve_res:?}"
            );
            assert!(
                !matches!(
                    room_rx.try_recv(),
                    Ok(ChatApprovalDecision::Approved { .. })
                ),
                "approval waiter must not receive Approved when room is {target_status:?}"
            );

            let bridge = CommsRoomApprovalBridge {
                engine: engine.clone(),
                backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
                auth: f.auth.clone(),
                ai_service: f.ai_service.clone(),
                org_id: f.org_id.clone(),
                room,
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a,
                approval_timeout: Some(Duration::from_secs(10)),
                interrupt_flag: Arc::new(AtomicBool::new(false)),
                interrupt_reason: Arc::new(StdMutex::new(None)),
                token_id_slot: Arc::new(StdMutex::new(None)),
            };
            assert!(
                !bridge.on_approval_wait_finished().await,
                "on_approval_wait_finished must return false when parent room is {target_status:?}"
            );
        }
    }

    #[tokio::test]
    async fn round2_cross_replica_approval_resolved_refuses_approved_true_for_terminal_turn() {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new();
        let prod_id = ProductId::new("prod_r2_xrep").unwrap();
        let agent_a = AgentId::new("agent_wake_a").unwrap();

        // Mark turn as `Failed` (and test `Interrupted` on the second turn) with NO local waiter
        // in `pending_inbox_approvals` to exercise the cross-replica branch.
        f.backend
            .complete_comms_turn(&CompleteCommsTurnInput {
                org_id: f.org_id.clone(),
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                status: CommsTurnStatus::Failed,
                error_message: Some("turn failed on owning replica".to_string()),
            })
            .await
            .unwrap();

        // Claim and interrupt the second turn as well.
        let claimed2 = f
            .backend
            .claim_next_queued_comms_turn(&f.org_id, &f.room_id)
            .await
            .unwrap();
        assert!(matches!(claimed2, ClaimNextCommsTurnResult::Claimed { .. }));
        f.backend
            .complete_comms_turn(&CompleteCommsTurnInput {
                org_id: f.org_id.clone(),
                room_id: f.room_id.clone(),
                turn_id: f.queued_turn_id.clone(),
                status: CommsTurnStatus::Interrupted,
                error_message: Some("turn interrupted on owning replica".to_string()),
            })
            .await
            .unwrap();

        for (card_suffix, turn_id) in [
            ("failed", &f.remote_turn_id),
            ("interrupted", &f.queued_turn_id),
        ] {
            let card_id = DecisionCardId::new(format!("card_r2_xrep_{card_suffix}")).unwrap();
            let mut card = DecisionCard::new(
                card_id.clone(),
                f.org_id.clone(),
                prod_id.clone(),
                "Approve action",
                DecisionCardKind::PlanActionApproval {
                    summary: "Run guarded command".to_string(),
                    action: ActionType::RunTests,
                    target_environment: None,
                    repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
                },
            )
            .unwrap();
            card.approve_plan_action(None, "owner-r2").unwrap();
            let now = Utc::now();
            let record = DecisionCardRecord {
                card,
                created_at: now,
                resolved_at: Some(now),
                inbox_metadata: json!({
                    "comms_approval": true,
                    "comms_room_id": f.room_id.as_str(),
                    "comms_turn_id": turn_id.as_str(),
                    "comms_agent_id": agent_a.as_str(),
                    "resolution_action": "accept",
                }),
            };

            let res = engine
                .on_decision_card_resolved(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    &record,
                )
                .await;
            assert_eq!(
                res,
                Some(false),
                "cross-replica resolution for terminal ({card_suffix}) turn must return Some(false)"
            );
        }

        let events = f
            .backend
            .list_comms_events_filtered(&f.org_id, &f.room_id, 0, true, 100)
            .await
            .unwrap();
        let resolved_events: Vec<_> = events
            .iter()
            .filter(|ev| ev.event_type == "approval_resolved")
            .collect();
        assert_eq!(resolved_events.len(), 2);
        for ev in resolved_events {
            assert_eq!(
                ev.payload_json.get("approved").and_then(Value::as_bool),
                Some(false),
                "cross-replica approval_resolved must never emit approved: true for terminal turn: {ev:?}"
            );
            assert_eq!(
                ev.payload_json.get("resolution").and_then(Value::as_str),
                Some("cancelled")
            );
        }
    }

    #[tokio::test]
    async fn round3_cross_replica_transient_list_turns_error_does_not_persist_cancelled_event() {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new();
        let prod_id = ProductId::new("prod_r3_xrep_err").unwrap();
        let agent_a = AgentId::new("agent_wake_a").unwrap();

        let card_id = DecisionCardId::new("card_r3_xrep_transient_err").unwrap();
        let mut card = DecisionCard::new(
            card_id.clone(),
            f.org_id.clone(),
            prod_id,
            "Approve action",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        card.approve_plan_action(None, "owner-r3").unwrap();
        let now = Utc::now();
        let record = DecisionCardRecord {
            card,
            created_at: now,
            resolved_at: Some(now),
            inbox_metadata: json!({
                "comms_approval": true,
                "comms_room_id": f.room_id.as_str(),
                "comms_turn_id": f.remote_turn_id.as_str(),
                "comms_agent_id": agent_a.as_str(),
                "resolution_action": "accept",
            }),
        };

        // Inject a transient error on `list_comms_turns`.
        *engine
            .test_fail_approval_list_comms_turns_remaining
            .lock()
            .unwrap() = 1;

        let res = engine
            .on_decision_card_resolved(
                &f.owner,
                &f.auth,
                &f.ai_service,
                &f.chat_runtime,
                &f.hosts,
                &record,
            )
            .await;
        assert_eq!(
            res,
            Some(false),
            "transient list_comms_turns error must return Some(false)"
        );

        let events = f
            .backend
            .list_comms_events_filtered(&f.org_id, &f.room_id, 0, true, 100)
            .await
            .unwrap();
        assert!(
            !events.iter().any(|ev| ev.event_type == "approval_resolved"),
            "transient list_comms_turns error must NOT persist premature approval_resolved(cancelled): {events:?}"
        );

        // Once the transient error clears on a non-owning replica while the turn is still
        // `Running`, `handle_comms_approval_card_resolved` returns `PendingOwnerReconcile`
        // (`on_decision_card_resolved` -> `Some(true)`) without publishing an optimistic
        // `approval_resolved(approved: true)` event; the owning replica emits the single
        // authoritative event once it confirms the lease and delivers to the waiter.
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &record)
                .await,
            CommsApprovalDeliveryOutcome::PendingOwnerReconcile
        );
        let retry_res = engine
            .on_decision_card_resolved(
                &f.owner,
                &f.auth,
                &f.ai_service,
                &f.chat_runtime,
                &f.hosts,
                &record,
            )
            .await;
        assert_eq!(retry_res, Some(true));
        let events_after = f
            .backend
            .list_comms_events_filtered(&f.org_id, &f.room_id, 0, true, 100)
            .await
            .unwrap();
        assert!(
            !events_after
                .iter()
                .any(|ev| ev.event_type == "approval_resolved"),
            "non-owning replica must NOT publish optimistic approval_resolved while turn is Running: {events_after:?}"
        );
    }

    #[tokio::test]
    async fn round3_renew_lease_persistent_error_fails_closed_after_bounded_retries() {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_secs(120))
            .with_approval_timeout(Duration::from_secs(30));

        let agent_a = AgentId::new("agent_wake_a").unwrap();
        let room = f
            .backend
            .get_comms_room(&f.org_id, &f.room_id)
            .await
            .unwrap()
            .expect("room exists");

        // 1. Transient errors (< 3 attempts) succeed via bounded retry.
        *engine.test_fail_renew_lease_remaining.lock().unwrap() = 2;
        let bridge = CommsRoomApprovalBridge {
            engine: engine.clone(),
            backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
            auth: f.auth.clone(),
            ai_service: f.ai_service.clone(),
            org_id: f.org_id.clone(),
            room: room.clone(),
            turn_id: f.remote_turn_id.clone(),
            target_agent_id: agent_a.clone(),
            approval_timeout: Some(Duration::from_secs(10)),
            interrupt_flag: Arc::new(AtomicBool::new(false)),
            interrupt_reason: Arc::new(StdMutex::new(None)),
            token_id_slot: Arc::new(StdMutex::new(None)),
        };
        assert!(
            bridge.on_approval_wait_finished().await,
            "on_approval_wait_finished must succeed when renewal recovers within 3 attempts"
        );
        assert_eq!(engine.test_renew_lease_calls.load(Ordering::SeqCst), 3);

        // 2. Persistent errors (>= 3 attempts) fail closed (`false`) and interrupt active turn.
        let t_flag = Arc::new(AtomicBool::new(false));
        engine.active_turns.lock().unwrap().insert(
            (f.org_id.clone(), f.room_id.clone()),
            ActiveRoomTurnControl {
                turn_id: f.remote_turn_id.clone(),
                interrupt_flag: Arc::clone(&t_flag),
                interrupt_reason: Arc::new(StdMutex::new(None)),
                cancel_notify: Arc::new(Notify::new()),
                wait_notify: Arc::new(Notify::new()),
                token_id: Arc::new(StdMutex::new(None)),
                auth: f.auth.clone(),
                provider: None,
                backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
                ai_service: f.ai_service.clone(),
                performed_room_action: Arc::new(AtomicBool::new(false)),
            },
        );
        engine.test_renew_lease_calls.store(0, Ordering::SeqCst);
        *engine.test_fail_renew_lease_remaining.lock().unwrap() = 5;
        assert!(
            !bridge.on_approval_wait_finished().await,
            "on_approval_wait_finished must fail closed (false) when renew_comms_turn_lease fails persistently"
        );
        assert_eq!(engine.test_renew_lease_calls.load(Ordering::SeqCst), 3);
        assert!(
            t_flag.load(Ordering::SeqCst),
            "active turn must be interrupted when lease renewal fails persistently"
        );

        // 3. `handle_comms_approval_card_resolved` fails closed on persistent lease renewal error.
        let prod_id = ProductId::new("prod_r3_renew_err").unwrap();
        let inbox_card_id = DecisionCardId::new("card_r3_inbox_renew_err").unwrap();
        let mut inbox_card = DecisionCard::new(
            inbox_card_id.clone(),
            f.org_id.clone(),
            prod_id,
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        inbox_card.approve_plan_action(None, "owner-r3").unwrap();
        let now = Utc::now();
        let inbox_record = DecisionCardRecord {
            card: inbox_card,
            created_at: now,
            resolved_at: Some(now),
            inbox_metadata: json!({
                "comms_approval": true,
                "comms_room_id": f.room_id.as_str(),
                "comms_turn_id": f.remote_turn_id.as_str(),
                "comms_agent_id": agent_a.as_str(),
                "resolution_action": "accept",
            }),
        };
        let (inbox_tx, mut inbox_rx) = oneshot::channel::<ChatApprovalDecision>();
        engine.pending_inbox_approvals.lock().unwrap().insert(
            (f.org_id.clone(), inbox_card_id.clone()),
            PendingInboxApprovalEntry {
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a,
                tx: inbox_tx,
            },
        );
        *engine.test_fail_renew_lease_remaining.lock().unwrap() = 5;
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &inbox_record)
                .await,
            CommsApprovalDeliveryOutcome::LeaseError,
            "handle_comms_approval_card_resolved must return LeaseError on persistent lease renewal error"
        );
        assert!(
            matches!(
                inbox_rx.try_recv(),
                Ok(ChatApprovalDecision::Rejected { .. })
            ),
            "inbox approval waiter must receive Rejected (never Approved) when lease renewal fails persistently"
        );
    }

    #[tokio::test]
    async fn round3_resolve_room_approval_rejects_inbox_card_when_turn_is_already_failed() {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new();
        let agent_a = AgentId::new("agent_wake_a").unwrap();

        // Create a real product + pending Decision Inbox approval card linked to `remote_turn_id`.
        let prod_id = ProductId::new("prod_r3_orphan").unwrap();
        let product = dispatch_core::Product::new(
            prod_id.clone(),
            f.org_id.clone(),
            "Core Product",
            "core-product",
            "Core product for approval tests",
            dispatch_core::ProductStatus::Active,
        )
        .unwrap();
        let policy = dispatch_core::ProductPolicy {
            org_id: f.org_id.clone(),
            product_id: prod_id.clone(),
            scope: dispatch_core::PolicyScope::new(vec![], vec![], vec![]).unwrap(),
            execution_guardrails: dispatch_core::ExecutionGuardrails::default(),
            project_guardrails: dispatch_core::ProjectGuardrails::default(),
        };
        f.backend
            .create_product_with_policy(&product, &policy, &[])
            .await
            .unwrap();

        let card_id = DecisionCardId::new("card_r3_orphan_failed_turn").unwrap();
        let card = DecisionCard::new(
            card_id.clone(),
            f.org_id.clone(),
            prod_id,
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        f.backend
            .create_decision_card_with_metadata(
                &card,
                &json!({
                    "comms_approval": true,
                    "comms_room_id": f.room_id.as_str(),
                    "comms_turn_id": f.remote_turn_id.as_str(),
                    "comms_agent_id": agent_a.as_str(),
                }),
            )
            .await
            .unwrap();

        // Transition the linked comms turn to `Failed` BEFORE the owner clicks Approve.
        f.backend
            .complete_comms_turn(&CompleteCommsTurnInput {
                org_id: f.org_id.clone(),
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                status: CommsTurnStatus::Failed,
                error_message: Some("turn already failed".to_string()),
            })
            .await
            .unwrap();

        let principal = OwnerPrincipal {
            session_id: "sess_owner_r3".to_string(),
            subject: "owner-r3".to_string(),
            email: Some("owner@example.com".to_string()),
            name: Some("Owner".to_string()),
            kind: crate::auth::SessionKind::WebCookie,
            expires_at: Utc::now() + ChronoDuration::hours(1),
        };

        let resolve_res = engine
            .resolve_room_approval(
                &f.owner,
                &f.auth,
                &f.ai_service,
                &f.chat_runtime,
                &f.hosts,
                &principal,
                Some(f.org_id.as_str()),
                &f.room_id,
                &card_id,
                ResolveCommsApprovalRequest {
                    approve: true,
                    note: None,
                },
            )
            .await;

        assert!(
            matches!(resolve_res, Err(OwnerError::Conflict(_))),
            "resolve_room_approval(approve: true) must return Conflict when linked turn is Failed, got: {resolve_res:?}"
        );

        // The Decision Inbox card MUST NOT be marked Approved (and must be cleanly cancelled).
        let stored_card = f
            .backend
            .get_decision_card_record(&f.org_id, &card_id)
            .await
            .unwrap()
            .expect("card exists");
        assert!(
            !stored_card.card.is_pending(),
            "orphaned pending inbox card should be cleanly cancelled"
        );
        assert!(
            !matches!(
                stored_card.card.resolution().map(|r| &r.resolution),
                Some(DecisionResolution::Approved { .. })
                    | Some(DecisionResolution::ExactPlanApproved { .. })
            ),
            "inbox card must NOT be marked Approved when turn is already Failed: {:?}",
            stored_card.card.resolution()
        );

        // Room events must contain `approval_resolved(approved: false, resolution: "cancelled")`
        // and NEVER `approved: true`.
        let events = f
            .backend
            .list_comms_events_filtered(&f.org_id, &f.room_id, 0, true, 100)
            .await
            .unwrap();
        let resolved_events: Vec<_> = events
            .iter()
            .filter(|ev| ev.event_type == "approval_resolved")
            .collect();
        assert_eq!(resolved_events.len(), 1);
        assert_eq!(
            resolved_events[0]
                .payload_json
                .get("approved")
                .and_then(Value::as_bool),
            Some(false)
        );
        assert_eq!(
            resolved_events[0]
                .payload_json
                .get("resolution")
                .and_then(Value::as_str),
            Some("cancelled")
        );
    }

    #[tokio::test]
    async fn round4_comms_approval_delivery_outcome_distinguishes_deferred_inactive_and_lease_error()
     {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new();
        let agent_a = AgentId::new("agent_wake_a").unwrap();

        let prod_id = ProductId::new("prod_r4_outcome").unwrap();
        let product = dispatch_core::Product::new(
            prod_id.clone(),
            f.org_id.clone(),
            "Core Product",
            "core-product-r4",
            "Core product for approval outcome tests",
            dispatch_core::ProductStatus::Active,
        )
        .unwrap();
        let policy = dispatch_core::ProductPolicy {
            org_id: f.org_id.clone(),
            product_id: prod_id.clone(),
            scope: dispatch_core::PolicyScope::new(vec![], vec![], vec![]).unwrap(),
            execution_guardrails: dispatch_core::ExecutionGuardrails::default(),
            project_guardrails: dispatch_core::ProjectGuardrails::default(),
        };
        f.backend
            .create_product_with_policy(&product, &policy, &[])
            .await
            .unwrap();

        let principal = OwnerPrincipal {
            session_id: "sess_owner_r4".to_string(),
            subject: "owner-r4".to_string(),
            email: Some("owner@example.com".to_string()),
            name: Some("Owner".to_string()),
            kind: crate::auth::SessionKind::WebCookie,
            expires_at: Utc::now() + ChronoDuration::hours(1),
        };

        // 1. `DeferredTransient`: pre-resolve `list_comms_turns` succeeds, Inbox card is durably
        //    Approved, then post-resolve `handle_comms_approval_card_resolved` hits a transient
        //    `list_comms_turns` error -> `resolve_room_approval` returns 200 OK (NOT 409 Conflict)
        //    and no premature `cancelled` event is recorded.
        let card_deferred_id = DecisionCardId::new("card_r4_deferred").unwrap();
        let card_deferred = DecisionCard::new(
            card_deferred_id.clone(),
            f.org_id.clone(),
            prod_id.clone(),
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        f.backend
            .create_decision_card_with_metadata(
                &card_deferred,
                &json!({
                    "comms_approval": true,
                    "comms_room_id": f.room_id.as_str(),
                    "comms_turn_id": f.remote_turn_id.as_str(),
                    "comms_agent_id": agent_a.as_str(),
                }),
            )
            .await
            .unwrap();

        *engine
            .test_fail_approval_list_comms_turns_skip
            .lock()
            .unwrap() = 1;
        *engine
            .test_fail_approval_list_comms_turns_remaining
            .lock()
            .unwrap() = 1;

        let deferred_res = engine
            .resolve_room_approval(
                &f.owner,
                &f.auth,
                &f.ai_service,
                &f.chat_runtime,
                &f.hosts,
                &principal,
                Some(f.org_id.as_str()),
                &f.room_id,
                &card_deferred_id,
                ResolveCommsApprovalRequest {
                    approve: true,
                    note: None,
                },
            )
            .await;
        assert!(
            deferred_res.is_ok(),
            "resolve_room_approval must return Ok on DeferredTransient (card durably Approved), got: {deferred_res:?}"
        );
        let events_deferred = f
            .backend
            .list_comms_events_filtered(&f.org_id, &f.room_id, 0, true, 100)
            .await
            .unwrap();
        assert!(
            !events_deferred
                .iter()
                .any(|ev| ev.event_type == "approval_resolved"),
            "DeferredTransient must not record premature approval_resolved: {events_deferred:?}"
        );

        // Directly verify `handle_comms_approval_card_resolved` returns `DeferredTransient`,
        // while `on_decision_card_resolved` returns `Some(false)`.
        let resolved_deferred = f
            .backend
            .get_decision_card_record(&f.org_id, &card_deferred_id)
            .await
            .unwrap()
            .expect("resolved card exists");
        *engine
            .test_fail_approval_list_comms_turns_remaining
            .lock()
            .unwrap() = 2;
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &resolved_deferred)
                .await,
            CommsApprovalDeliveryOutcome::DeferredTransient
        );
        assert_eq!(
            engine
                .on_decision_card_resolved(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    &resolved_deferred,
                )
                .await,
            Some(false)
        );

        // 2. `LeaseError`: local waiter fails persistent lease confirmation -> `LeaseError`,
        //    and `resolve_room_approval` returns `ServiceUnavailable` (not `Conflict`).
        let card_lease_id = DecisionCardId::new("card_r4_lease_err").unwrap();
        let card_lease = DecisionCard::new(
            card_lease_id.clone(),
            f.org_id.clone(),
            prod_id.clone(),
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        f.backend
            .create_decision_card_with_metadata(
                &card_lease,
                &json!({
                    "comms_approval": true,
                    "comms_room_id": f.room_id.as_str(),
                    "comms_turn_id": f.remote_turn_id.as_str(),
                    "comms_agent_id": agent_a.as_str(),
                }),
            )
            .await
            .unwrap();
        let (lease_tx, mut lease_rx) = oneshot::channel::<ChatApprovalDecision>();
        engine.pending_inbox_approvals.lock().unwrap().insert(
            (f.org_id.clone(), card_lease_id.clone()),
            PendingInboxApprovalEntry {
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a.clone(),
                tx: lease_tx,
            },
        );
        // Skip the pre-resolve lease check so `resolve_inbox_card` commits and the post-resolve
        // `handle_comms_approval_card_resolved` -> `CommsApprovalDeliveryOutcome::LeaseError`
        // branch is exercised in `resolve_room_approval`.
        *engine.test_fail_renew_lease_skip.lock().unwrap() = 1;
        *engine.test_fail_renew_lease_remaining.lock().unwrap() = 5;
        let lease_err_res = engine
            .resolve_room_approval(
                &f.owner,
                &f.auth,
                &f.ai_service,
                &f.chat_runtime,
                &f.hosts,
                &principal,
                Some(f.org_id.as_str()),
                &f.room_id,
                &card_lease_id,
                ResolveCommsApprovalRequest {
                    approve: true,
                    note: None,
                },
            )
            .await;
        *engine.test_fail_renew_lease_remaining.lock().unwrap() = 0;
        assert!(
            matches!(
                lease_err_res,
                Err(OwnerError::ServiceUnavailable(
                    "failed to confirm comms turn lease"
                ))
            ),
            "resolve_room_approval must hit post-resolve LeaseError ServiceUnavailable branch, got: {lease_err_res:?}"
        );
        assert!(matches!(
            lease_rx.try_recv(),
            Ok(ChatApprovalDecision::Rejected {
                resolution,
                reason: Some(reason),
                ..
            }) if resolution == "cancelled" && reason == "unable to confirm comms turn lease"
        ));
        let resolved_lease_card = f
            .backend
            .get_decision_card_record(&f.org_id, &card_lease_id)
            .await
            .unwrap()
            .expect("resolved lease-error card exists");
        assert!(
            !resolved_lease_card.card.is_pending(),
            "card should have been durably resolved before post-resolve LeaseError"
        );
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &resolved_lease_card)
                .await,
            CommsApprovalDeliveryOutcome::LeaseError
        );
        assert_eq!(
            engine
                .on_decision_card_resolved(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    &resolved_lease_card,
                )
                .await,
            Some(false)
        );

        // 3. `TurnInactive`: once turn transitions to Failed, `handle_comms_approval_card_resolved`
        //    returns `TurnInactive` and `on_decision_card_resolved` returns `Some(false)` even on
        //    repeated calls.
        f.backend
            .complete_comms_turn(&CompleteCommsTurnInput {
                org_id: f.org_id.clone(),
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                status: CommsTurnStatus::Failed,
                error_message: Some("turn failed".to_string()),
            })
            .await
            .unwrap();
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &resolved_deferred)
                .await,
            CommsApprovalDeliveryOutcome::TurnInactive
        );
        assert_eq!(
            engine
                .on_decision_card_resolved(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    &resolved_deferred,
                )
                .await,
            Some(false)
        );
        assert_eq!(
            engine
                .on_decision_card_resolved(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    &resolved_deferred,
                )
                .await,
            Some(false)
        );
    }

    #[tokio::test]
    async fn round4_records_cancelled_approval_resolved_on_lease_error_and_reconciler_failures() {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_secs(120))
            .with_approval_timeout(Duration::from_millis(200));
        let agent_a = AgentId::new("agent_wake_a").unwrap();
        let room = f
            .backend
            .get_comms_room(&f.org_id, &f.room_id)
            .await
            .unwrap()
            .expect("room exists");

        let prod_id = ProductId::new("prod_r4_cancel_ev").unwrap();
        let product = dispatch_core::Product::new(
            prod_id.clone(),
            f.org_id.clone(),
            "Core Product",
            "core-product-r4-cancel",
            "Core product for cancelled approval event tests",
            dispatch_core::ProductStatus::Active,
        )
        .unwrap();
        let policy = dispatch_core::ProductPolicy {
            org_id: f.org_id.clone(),
            product_id: prod_id.clone(),
            scope: dispatch_core::PolicyScope::new(vec![], vec![], vec![]).unwrap(),
            execution_guardrails: dispatch_core::ExecutionGuardrails::default(),
            project_guardrails: dispatch_core::ProjectGuardrails::default(),
        };
        f.backend
            .create_product_with_policy(&product, &policy, &[])
            .await
            .unwrap();

        // 1. `handle_comms_approval_card_resolved` `Err(err)` arm persists
        //    `approval_resolved(approved: false, resolution: "cancelled")`.
        let card_handler_err_id = DecisionCardId::new("card_r4_handler_lease_err").unwrap();
        let mut card_handler_err = DecisionCard::new(
            card_handler_err_id.clone(),
            f.org_id.clone(),
            prod_id.clone(),
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        card_handler_err
            .approve_plan_action(None, "owner-r4")
            .unwrap();
        let now = Utc::now();
        let rec_handler_err = DecisionCardRecord {
            card: card_handler_err,
            created_at: now,
            resolved_at: Some(now),
            inbox_metadata: json!({
                "comms_approval": true,
                "comms_room_id": f.room_id.as_str(),
                "comms_turn_id": f.remote_turn_id.as_str(),
                "comms_agent_id": agent_a.as_str(),
                "resolution_action": "accept",
            }),
        };
        let (tx1, mut rx1) = oneshot::channel::<ChatApprovalDecision>();
        engine.pending_inbox_approvals.lock().unwrap().insert(
            (f.org_id.clone(), card_handler_err_id.clone()),
            PendingInboxApprovalEntry {
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a.clone(),
                tx: tx1,
            },
        );
        *engine.test_fail_renew_lease_remaining.lock().unwrap() = 5;
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &rec_handler_err)
                .await,
            CommsApprovalDeliveryOutcome::LeaseError
        );
        assert!(matches!(
            rx1.try_recv(),
            Ok(ChatApprovalDecision::Rejected { resolution, .. }) if resolution == "cancelled"
        ));

        // 2. Reconciler heartbeat `Err(err)` arm persists
        //    `approval_resolved(approved: false, resolution: "cancelled")`.
        let card_rec_err_id = DecisionCardId::new("card_r4_reconcile_lease_err").unwrap();
        let card_rec_err = DecisionCard::new(
            card_rec_err_id.clone(),
            f.org_id.clone(),
            prod_id.clone(),
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        f.backend
            .create_decision_card_with_metadata(
                &card_rec_err,
                &json!({
                    "comms_approval": true,
                    "comms_room_id": f.room_id.as_str(),
                    "comms_turn_id": f.remote_turn_id.as_str(),
                    "comms_agent_id": agent_a.as_str(),
                }),
            )
            .await
            .unwrap();
        f.backend
            .resolve_decision_card_atomic(
                &f.org_id,
                &card_rec_err_id,
                &ResolveDecisionCardInput {
                    action: InboxResolutionAction::Accept,
                    selected_option: None,
                    note: None,
                    terminal_outcome: None,
                    operator_id: "owner-r4".to_string(),
                },
            )
            .await
            .unwrap();
        let (tx2, rx2) = oneshot::channel::<ChatApprovalDecision>();
        engine.pending_inbox_approvals.lock().unwrap().insert(
            (f.org_id.clone(), card_rec_err_id.clone()),
            PendingInboxApprovalEntry {
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a.clone(),
                tx: tx2,
            },
        );
        let bridge = CommsRoomApprovalBridge {
            engine: engine.clone(),
            backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
            auth: f.auth.clone(),
            ai_service: f.ai_service.clone(),
            org_id: f.org_id.clone(),
            room: room.clone(),
            turn_id: f.remote_turn_id.clone(),
            target_agent_id: agent_a.clone(),
            approval_timeout: Some(Duration::from_millis(200)),
            interrupt_flag: Arc::new(AtomicBool::new(false)),
            interrupt_reason: Arc::new(StdMutex::new(None)),
            token_id_slot: Arc::new(StdMutex::new(None)),
        };
        *engine.test_fail_renew_lease_remaining.lock().unwrap() = 5;
        let stop2 = bridge.spawn_lease_and_reconcile_heartbeat(Some(card_rec_err_id.clone()));
        let dec2 = tokio::time::timeout(Duration::from_secs(3), rx2)
            .await
            .expect("reconciler Err arm should wake waiter")
            .expect("waiter channel open");
        assert!(matches!(
            dec2,
            ChatApprovalDecision::Rejected { resolution, .. } if resolution == "cancelled"
        ));

        // 3. Reconciler heartbeat `Ok(false)` arm (turn lease lost) persists
        //    `approval_resolved(approved: false, resolution: "cancelled")`.
        *engine.test_fail_renew_lease_remaining.lock().unwrap() = 0;
        f.backend
            .complete_comms_turn(&CompleteCommsTurnInput {
                org_id: f.org_id.clone(),
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                status: CommsTurnStatus::Failed,
                error_message: Some("lease lost before reconcile".to_string()),
            })
            .await
            .unwrap();
        let card_rec_lost_id = DecisionCardId::new("card_r4_reconcile_lease_lost").unwrap();
        let card_rec_lost = DecisionCard::new(
            card_rec_lost_id.clone(),
            f.org_id.clone(),
            prod_id,
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        f.backend
            .create_decision_card_with_metadata(
                &card_rec_lost,
                &json!({
                    "comms_approval": true,
                    "comms_room_id": f.room_id.as_str(),
                    "comms_turn_id": f.remote_turn_id.as_str(),
                    "comms_agent_id": agent_a.as_str(),
                }),
            )
            .await
            .unwrap();
        f.backend
            .resolve_decision_card_atomic(
                &f.org_id,
                &card_rec_lost_id,
                &ResolveDecisionCardInput {
                    action: InboxResolutionAction::Accept,
                    selected_option: None,
                    note: None,
                    terminal_outcome: None,
                    operator_id: "owner-r4".to_string(),
                },
            )
            .await
            .unwrap();
        let (tx3, rx3) = oneshot::channel::<ChatApprovalDecision>();
        engine.pending_inbox_approvals.lock().unwrap().insert(
            (f.org_id.clone(), card_rec_lost_id.clone()),
            PendingInboxApprovalEntry {
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a,
                tx: tx3,
            },
        );
        let stop3 = bridge.spawn_lease_and_reconcile_heartbeat(Some(card_rec_lost_id.clone()));
        let dec3 = tokio::time::timeout(Duration::from_secs(3), rx3)
            .await
            .expect("reconciler Ok(false) arm should wake waiter")
            .expect("waiter channel open");
        assert!(matches!(
            dec3,
            ChatApprovalDecision::Rejected { resolution, .. } if resolution == "cancelled"
        ));

        // Wait briefly for the spawned reconciler tasks to finish persisting their events.
        let expected_cards = [
            card_handler_err_id.as_str(),
            card_rec_err_id.as_str(),
            card_rec_lost_id.as_str(),
        ];
        let mut found_all = false;
        for _ in 0..100 {
            let events = f
                .backend
                .list_comms_events_filtered(&f.org_id, &f.room_id, 0, true, 100)
                .await
                .unwrap();
            let matching: Vec<_> = events
                .iter()
                .filter(|ev| {
                    ev.event_type == "approval_resolved"
                        && ev.payload_json.get("approved").and_then(Value::as_bool) == Some(false)
                        && ev.payload_json.get("resolution").and_then(Value::as_str)
                            == Some("cancelled")
                })
                .collect();
            if expected_cards.iter().all(|cid| {
                matching.iter().any(|ev| {
                    ev.payload_json
                        .get("decision_card_id")
                        .and_then(Value::as_str)
                        == Some(*cid)
                })
            }) {
                found_all = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        drop(stop2);
        drop(stop3);
        assert!(
            found_all,
            "all 3 fail-closed branches must persist approval_resolved(approved: false, resolution: cancelled)"
        );
    }

    #[tokio::test]
    async fn round5_cross_replica_optimistic_approved_overridden_by_owner_reconciler_lease_failure()
    {
        let f = setup_wake_test_fixture(true).await;
        let non_owner_engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_secs(120))
            .with_approval_timeout(Duration::from_millis(200));
        let owner_engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_secs(120))
            .with_approval_timeout(Duration::from_millis(200));
        let agent_a = AgentId::new("agent_wake_a").unwrap();
        let room = f
            .backend
            .get_comms_room(&f.org_id, &f.room_id)
            .await
            .unwrap()
            .expect("room exists");

        let prod_id = ProductId::new("prod_r5_override").unwrap();
        let product = dispatch_core::Product::new(
            prod_id.clone(),
            f.org_id.clone(),
            "Core Product",
            "core-product-r5-override",
            "Core product for cross-replica approval override tests",
            dispatch_core::ProductStatus::Active,
        )
        .unwrap();
        let policy = dispatch_core::ProductPolicy {
            org_id: f.org_id.clone(),
            product_id: prod_id.clone(),
            scope: dispatch_core::PolicyScope::new(vec![], vec![], vec![]).unwrap(),
            execution_guardrails: dispatch_core::ExecutionGuardrails::default(),
            project_guardrails: dispatch_core::ProjectGuardrails::default(),
        };
        f.backend
            .create_product_with_policy(&product, &policy, &[])
            .await
            .unwrap();

        let card_id = DecisionCardId::new("card_r5_override").unwrap();
        let card = DecisionCard::new(
            card_id.clone(),
            f.org_id.clone(),
            prod_id,
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        f.backend
            .create_decision_card_with_metadata(
                &card,
                &json!({
                    "comms_approval": true,
                    "comms_room_id": f.room_id.as_str(),
                    "comms_turn_id": f.remote_turn_id.as_str(),
                    "comms_agent_id": agent_a.as_str(),
                }),
            )
            .await
            .unwrap();
        f.backend
            .resolve_decision_card_atomic(
                &f.org_id,
                &card_id,
                &ResolveDecisionCardInput {
                    action: InboxResolutionAction::Accept,
                    selected_option: None,
                    note: None,
                    terminal_outcome: None,
                    operator_id: "owner-r5".to_string(),
                },
            )
            .await
            .unwrap();
        let resolved_record = f
            .backend
            .get_decision_card_record(&f.org_id, &card_id)
            .await
            .unwrap()
            .expect("resolved card exists");

        // 1. Non-owning replica (no local waiter) sees `Running` turn -> returns
        //    `PendingOwnerReconcile` (`Some(true)`) and does NOT emit an optimistic
        //    `approval_resolved(approved: true)` event.
        assert_eq!(
            non_owner_engine
                .handle_comms_approval_card_resolved(&f.owner, &resolved_record)
                .await,
            CommsApprovalDeliveryOutcome::PendingOwnerReconcile
        );
        assert_eq!(
            non_owner_engine
                .on_decision_card_resolved(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    &resolved_record,
                )
                .await,
            Some(true)
        );
        assert!(
            non_owner_engine
                .latest_approval_resolved_event_for_card(
                    f.backend.as_ref(),
                    &f.org_id,
                    &f.room_id,
                    &card_id,
                )
                .await
                .unwrap()
                .is_none(),
            "non-owning replica must not emit optimistic approval_resolved while turn is Running"
        );

        // 2. Owning replica's reconciler claims its local waiter and fails lease confirmation;
        //    it emits the single authoritative `cancelled` event.
        let (tx, rx) = oneshot::channel::<ChatApprovalDecision>();
        owner_engine.pending_inbox_approvals.lock().unwrap().insert(
            (f.org_id.clone(), card_id.clone()),
            PendingInboxApprovalEntry {
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a.clone(),
                tx,
            },
        );
        let bridge = CommsRoomApprovalBridge {
            engine: owner_engine.clone(),
            backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
            auth: f.auth.clone(),
            ai_service: f.ai_service.clone(),
            org_id: f.org_id.clone(),
            room,
            turn_id: f.remote_turn_id.clone(),
            target_agent_id: agent_a,
            approval_timeout: Some(Duration::from_millis(200)),
            interrupt_flag: Arc::new(AtomicBool::new(false)),
            interrupt_reason: Arc::new(StdMutex::new(None)),
            token_id_slot: Arc::new(StdMutex::new(None)),
        };
        *owner_engine.test_fail_renew_lease_remaining.lock().unwrap() = 5;
        let stop = bridge.spawn_lease_and_reconcile_heartbeat(Some(card_id.clone()));
        let dec = tokio::time::timeout(Duration::from_secs(3), rx)
            .await
            .expect("reconciler Err arm should wake local waiter")
            .expect("waiter channel open");
        assert!(matches!(
            dec,
            ChatApprovalDecision::Rejected {
                resolution,
                reason: Some(reason),
                ..
            } if resolution == "cancelled" && reason == "unable to confirm comms turn lease"
        ));

        let mut recorded = false;
        for _ in 0..100 {
            if let Ok(Some(latest)) = owner_engine
                .latest_approval_resolved_event_for_card(
                    f.backend.as_ref(),
                    &f.org_id,
                    &f.room_id,
                    &card_id,
                )
                .await
                && !latest.approved
                && latest.resolution == "cancelled"
                && latest.reason.as_deref() == Some("unable to confirm comms turn lease")
            {
                recorded = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        drop(stop);
        assert!(
            recorded,
            "owning-replica reconciler lease failure must emit authoritative cancelled approval_resolved event"
        );
        let all_resolved: Vec<_> = f
            .backend
            .list_comms_events(&f.org_id, &f.room_id, 0)
            .await
            .unwrap()
            .into_iter()
            .filter(|ev| ev.event_type == "approval_resolved")
            .collect();
        assert_eq!(
            all_resolved.len(),
            1,
            "only the single authoritative cancelled event should exist: {all_resolved:?}"
        );

        // 3. Subsequent cross-replica inspection reflects the authoritative `LeaseError` outcome.
        assert_eq!(
            non_owner_engine
                .handle_comms_approval_card_resolved(&f.owner, &resolved_record)
                .await,
            CommsApprovalDeliveryOutcome::LeaseError
        );
        assert_eq!(
            non_owner_engine
                .on_decision_card_resolved(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    &resolved_record,
                )
                .await,
            Some(false)
        );
    }

    #[tokio::test]
    async fn round5_losing_racer_does_not_interrupt_or_overwrite_winning_approval() {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_secs(120))
            .with_approval_timeout(Duration::from_millis(200));
        let agent_a = AgentId::new("agent_wake_a").unwrap();
        let room = f
            .backend
            .get_comms_room(&f.org_id, &f.room_id)
            .await
            .unwrap()
            .expect("room exists");

        let prod_id = ProductId::new("prod_r5_racer").unwrap();
        let product = dispatch_core::Product::new(
            prod_id.clone(),
            f.org_id.clone(),
            "Core Product",
            "core-product-r5-racer",
            "Core product for losing racer guard tests",
            dispatch_core::ProductStatus::Active,
        )
        .unwrap();
        let policy = dispatch_core::ProductPolicy {
            org_id: f.org_id.clone(),
            product_id: prod_id.clone(),
            scope: dispatch_core::PolicyScope::new(vec![], vec![], vec![]).unwrap(),
            execution_guardrails: dispatch_core::ExecutionGuardrails::default(),
            project_guardrails: dispatch_core::ProjectGuardrails::default(),
        };
        f.backend
            .create_product_with_policy(&product, &policy, &[])
            .await
            .unwrap();

        let card_id = DecisionCardId::new("card_r5_racer").unwrap();
        let card = DecisionCard::new(
            card_id.clone(),
            f.org_id.clone(),
            prod_id,
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        f.backend
            .create_decision_card_with_metadata(
                &card,
                &json!({
                    "comms_approval": true,
                    "comms_room_id": f.room_id.as_str(),
                    "comms_turn_id": f.remote_turn_id.as_str(),
                    "comms_agent_id": agent_a.as_str(),
                }),
            )
            .await
            .unwrap();
        f.backend
            .resolve_decision_card_atomic(
                &f.org_id,
                &card_id,
                &ResolveDecisionCardInput {
                    action: InboxResolutionAction::Accept,
                    selected_option: None,
                    note: None,
                    terminal_outcome: None,
                    operator_id: "owner-r5".to_string(),
                },
            )
            .await
            .unwrap();

        // Simulate winning racer: active turn already resumed, `approved: true` already persisted,
        // and local waiter already removed from `pending_inbox_approvals`.
        let interrupt_flag = Arc::new(AtomicBool::new(false));
        let interrupt_reason = Arc::new(StdMutex::new(None));
        engine.active_turns.lock().unwrap().insert(
            (f.org_id.clone(), f.room_id.clone()),
            ActiveRoomTurnControl {
                turn_id: f.remote_turn_id.clone(),
                provider: None,
                interrupt_flag: Arc::clone(&interrupt_flag),
                interrupt_reason: Arc::clone(&interrupt_reason),
                wait_notify: Arc::new(Notify::new()),
                cancel_notify: Arc::new(Notify::new()),
                token_id: Arc::new(StdMutex::new(None)),
                performed_room_action: Arc::new(AtomicBool::new(false)),
                auth: f.auth.clone(),
                backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
                ai_service: f.ai_service.clone(),
            },
        );
        engine
            .record_and_publish_event(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                Some(f.remote_turn_id.clone()),
                "approval_resolved",
                json!({
                    "turn_id": f.remote_turn_id,
                    "target_agent_id": agent_a,
                    "decision_card_id": card_id,
                    "approved": true,
                    "resolution": "approved",
                    "reason": Value::Null,
                }),
            )
            .await
            .unwrap();

        // Losing reconciler hits `Err(err)` after the waiter is already gone.
        let bridge = CommsRoomApprovalBridge {
            engine: engine.clone(),
            backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
            auth: f.auth.clone(),
            ai_service: f.ai_service.clone(),
            org_id: f.org_id.clone(),
            room,
            turn_id: f.remote_turn_id.clone(),
            target_agent_id: agent_a,
            approval_timeout: Some(Duration::from_millis(200)),
            interrupt_flag: Arc::clone(&interrupt_flag),
            interrupt_reason,
            token_id_slot: Arc::new(StdMutex::new(None)),
        };
        *engine.test_fail_renew_lease_remaining.lock().unwrap() = 5;
        let stop = bridge.spawn_lease_and_reconcile_heartbeat(Some(card_id.clone()));
        let mut ran = false;
        for _ in 0..100 {
            if engine.test_renew_lease_calls.load(Ordering::SeqCst) >= 3 {
                ran = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Give the reconciler loop a brief moment to complete its `Err(err)` arm after attempt 3.
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(stop);
        assert!(ran, "reconciler should have run its lease renewal attempts");
        assert!(
            !interrupt_flag.load(Ordering::SeqCst),
            "losing reconciler must NOT interrupt an already-resumed turn on transient lease error"
        );
        let latest = engine
            .latest_approval_resolved_event_for_card(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                &card_id,
            )
            .await
            .unwrap()
            .expect("winning approval_resolved event must remain present");
        assert!(
            latest.approved && latest.resolution == "approved",
            "losing reconciler must NOT overwrite winning approved: true event, got: {latest:?}"
        );
    }

    #[tokio::test]
    async fn round6_targeted_latest_approval_event_query_past_100_events_and_propagates_errors() {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new();
        let agent_a = AgentId::new("agent_wake_a").unwrap();
        let prod_id = ProductId::new("prod_r6_targeted").unwrap();

        let card_id = DecisionCardId::new("card_r6_old_resolved").unwrap();
        engine
            .record_and_publish_event(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                Some(f.remote_turn_id.clone()),
                "approval_resolved",
                json!({
                    "turn_id": f.remote_turn_id,
                    "target_agent_id": agent_a,
                    "decision_card_id": card_id,
                    "approved": false,
                    "resolution": "cancelled",
                    "reason": "unable to confirm comms turn lease",
                }),
            )
            .await
            .unwrap();

        // Append 150 subsequent non-delta events so the old 100-event tail window would miss it.
        for idx in 0..150 {
            f.backend
                .append_comms_event(&AppendCommsEventInput {
                    org_id: f.org_id.clone(),
                    room_id: f.room_id.clone(),
                    turn_id: None,
                    event_type: "message_posted".to_string(),
                    payload_json: json!({ "idx": idx }),
                })
                .await
                .unwrap();
        }

        let latest = engine
            .latest_approval_resolved_event_for_card(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                &card_id,
            )
            .await
            .unwrap()
            .expect("targeted lookup must find approval_resolved past 150 later events");
        assert!(!latest.approved);
        assert_eq!(latest.resolution, "cancelled");
        assert_eq!(
            latest.reason.as_deref(),
            Some("unable to confirm comms turn lease")
        );

        let mut card = DecisionCard::new(
            card_id.clone(),
            f.org_id.clone(),
            prod_id,
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        card.approve_plan_action(None, "owner-r6").unwrap();
        let now = Utc::now();
        let record = DecisionCardRecord {
            card,
            created_at: now,
            resolved_at: Some(now),
            inbox_metadata: json!({
                "comms_approval": true,
                "comms_room_id": f.room_id.as_str(),
                "comms_turn_id": f.remote_turn_id.as_str(),
                "comms_agent_id": agent_a.as_str(),
                "resolution_action": "accept",
            }),
        };

        // Cross-replica lookup must still see the old `cancelled` (lease error) event and return
        // `LeaseError` rather than missing it past the 100-event window.
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &record)
                .await,
            CommsApprovalDeliveryOutcome::LeaseError
        );

        // Injecting a transient lookup error must propagate `DeferredTransient` and `Some(false)`
        // without swallowing `Err` into `None` or emitting a bogus event.
        *engine
            .test_fail_latest_approval_event_remaining
            .lock()
            .unwrap() = 2;
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &record)
                .await,
            CommsApprovalDeliveryOutcome::DeferredTransient
        );
        assert_eq!(
            engine
                .on_decision_card_resolved(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    &record,
                )
                .await,
            Some(false)
        );
    }

    #[tokio::test]
    async fn round6_cross_replica_completed_turn_does_not_emit_cancelled() {
        let f = setup_wake_test_fixture(true).await;
        let non_owner_engine = CommsRuntimeEngine::new();
        let agent_a = AgentId::new("agent_wake_a").unwrap();
        let prod_id = ProductId::new("prod_r6_completed").unwrap();

        // Transition the linked turn to `Completed` without a recorded `approval_resolved` event.
        f.backend
            .complete_comms_turn(&CompleteCommsTurnInput {
                org_id: f.org_id.clone(),
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                status: CommsTurnStatus::Completed,
                error_message: None,
            })
            .await
            .unwrap();

        let card_id = DecisionCardId::new("card_r6_completed_turn").unwrap();
        let mut card = DecisionCard::new(
            card_id.clone(),
            f.org_id.clone(),
            prod_id,
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        card.approve_plan_action(None, "owner-r6").unwrap();
        let now = Utc::now();
        let record = DecisionCardRecord {
            card,
            created_at: now,
            resolved_at: Some(now),
            inbox_metadata: json!({
                "comms_approval": true,
                "comms_room_id": f.room_id.as_str(),
                "comms_turn_id": f.remote_turn_id.as_str(),
                "comms_agent_id": agent_a.as_str(),
                "resolution_action": "accept",
            }),
        };

        assert_eq!(
            non_owner_engine
                .handle_comms_approval_card_resolved(&f.owner, &record)
                .await,
            CommsApprovalDeliveryOutcome::Delivered
        );
        assert_eq!(
            non_owner_engine
                .on_decision_card_resolved(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    &record,
                )
                .await,
            Some(true)
        );
        assert!(
            non_owner_engine
                .latest_approval_resolved_event_for_card(
                    f.backend.as_ref(),
                    &f.org_id,
                    &f.room_id,
                    &card_id,
                )
                .await
                .unwrap()
                .is_none(),
            "cross-replica handler must NOT emit cancelled for an already-Completed turn"
        );
    }

    #[tokio::test]
    async fn round6_dropping_unclaimed_pending_approval_after_already_resolved_emits_cancelled() {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_secs(120))
            .with_approval_timeout(Duration::from_secs(30));
        let agent_a = AgentId::new("agent_wake_a").unwrap();

        // Bind a product to the room so `request_approval` creates a real Decision Inbox card.
        let prod_id = ProductId::new("prod_r6_drop").unwrap();
        let product = dispatch_core::Product::new(
            prod_id.clone(),
            f.org_id.clone(),
            "Core Product",
            "core-product-r6-drop",
            "Core product for drop hook tests",
            dispatch_core::ProductStatus::Active,
        )
        .unwrap();
        let policy = dispatch_core::ProductPolicy {
            org_id: f.org_id.clone(),
            product_id: prod_id.clone(),
            scope: dispatch_core::PolicyScope::new(vec![], vec![], vec![]).unwrap(),
            execution_guardrails: dispatch_core::ExecutionGuardrails::default(),
            project_guardrails: dispatch_core::ProjectGuardrails::default(),
        };
        f.backend
            .create_product_with_policy(&product, &policy, &[])
            .await
            .unwrap();

        let mut room = f
            .backend
            .get_comms_room(&f.org_id, &f.room_id)
            .await
            .unwrap()
            .expect("room exists");
        room.product_id = Some(prod_id);

        let bridge = CommsRoomApprovalBridge {
            engine: engine.clone(),
            backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
            auth: f.auth.clone(),
            ai_service: f.ai_service.clone(),
            org_id: f.org_id.clone(),
            room,
            turn_id: f.remote_turn_id.clone(),
            target_agent_id: agent_a,
            approval_timeout: Some(Duration::from_secs(30)),
            interrupt_flag: Arc::new(AtomicBool::new(false)),
            interrupt_reason: Arc::new(StdMutex::new(None)),
            token_id_slot: Arc::new(StdMutex::new(None)),
        };

        let pending = bridge
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "Run guarded command".to_string(),
                repository: Some("acme/core".to_string()),
            })
            .await
            .expect("request_approval should return PendingChatApproval");
        let card_id = pending.decision_card_id().clone();

        // Simulate a non-owning replica approving the Inbox card in storage while the owning
        // replica's waiter is still unclaimed (and before the reconciler runs).
        f.backend
            .resolve_decision_card_atomic(
                &f.org_id,
                &card_id,
                &ResolveDecisionCardInput {
                    action: InboxResolutionAction::Accept,
                    selected_option: None,
                    note: None,
                    terminal_outcome: None,
                    operator_id: "owner-r6".to_string(),
                },
            )
            .await
            .unwrap();

        // Drop the unclaimed `PendingChatApproval` (e.g. turn cancelled/panicked before delivery).
        drop(pending);

        let mut emitted = None;
        for _ in 0..100 {
            if let Some(latest) = engine
                .latest_approval_resolved_event_for_card(
                    f.backend.as_ref(),
                    &f.org_id,
                    &f.room_id,
                    &card_id,
                )
                .await
                .unwrap()
            {
                emitted = Some(latest);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let emitted = emitted.expect(
            "dropping unclaimed PendingChatApproval after AlreadyResolved must emit approval_resolved(cancelled)",
        );
        assert!(!emitted.approved);
        assert_eq!(emitted.resolution, "cancelled");
        assert_eq!(
            emitted.reason.as_deref(),
            Some("approval wait ended before decision delivery")
        );

        // Also verify that if an explicit owner rejection (`approved: false, resolution: "rejected"`)
        // was already recorded for a card, dropping an unclaimed `PendingChatApproval` does NOT
        // overwrite it with `cancelled`.
        let pending2 = bridge
            .request_approval(ChatApprovalRequest {
                action: ActionType::RunTests,
                summary: "Run guarded command 2".to_string(),
                repository: Some("acme/core".to_string()),
            })
            .await
            .expect("request_approval should return second PendingChatApproval");
        let card_id2 = pending2.decision_card_id().clone();
        f.backend
            .resolve_decision_card_atomic(
                &f.org_id,
                &card_id2,
                &ResolveDecisionCardInput {
                    action: InboxResolutionAction::RequestChanges,
                    selected_option: None,
                    note: Some("Explicit owner rejection".to_string()),
                    terminal_outcome: None,
                    operator_id: "owner-r6".to_string(),
                },
            )
            .await
            .unwrap();
        engine
            .record_and_publish_event(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                Some(f.remote_turn_id.clone()),
                "approval_resolved",
                json!({
                    "turn_id": f.remote_turn_id,
                    "target_agent_id": bridge.target_agent_id,
                    "decision_card_id": card_id2,
                    "approved": false,
                    "resolution": "rejected",
                    "reason": "Explicit owner rejection",
                }),
            )
            .await
            .unwrap();
        drop(pending2);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let latest2 = engine
            .latest_approval_resolved_event_for_card(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                &card_id2,
            )
            .await
            .unwrap()
            .expect("explicit rejection event must remain");
        assert!(!latest2.approved);
        assert_eq!(latest2.resolution, "rejected");
        assert_eq!(latest2.reason.as_deref(), Some("Explicit owner rejection"));
    }

    #[tokio::test]
    async fn round6_rejection_on_lease_loss_or_error_returns_delivered_consistently() {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_secs(120))
            .with_approval_timeout(Duration::from_secs(30));
        let agent_a = AgentId::new("agent_wake_a").unwrap();
        let prod_id = ProductId::new("prod_r6_reject").unwrap();

        // 1. Explicit owner rejection hitting persistent lease error (`Err`) returns `Delivered`
        //    on both first call and subsequent replay.
        let card_err_id = DecisionCardId::new("card_r6_reject_lease_err").unwrap();
        let mut card_err = DecisionCard::new(
            card_err_id.clone(),
            f.org_id.clone(),
            prod_id.clone(),
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        card_err.reject("No thanks", "owner-r6").unwrap();
        let now = Utc::now();
        let rec_err = DecisionCardRecord {
            card: card_err,
            created_at: now,
            resolved_at: Some(now),
            inbox_metadata: json!({
                "comms_approval": true,
                "comms_room_id": f.room_id.as_str(),
                "comms_turn_id": f.remote_turn_id.as_str(),
                "comms_agent_id": agent_a.as_str(),
                "resolution_action": "request_changes",
            }),
        };
        let (tx1, mut rx1) = oneshot::channel::<ChatApprovalDecision>();
        engine.pending_inbox_approvals.lock().unwrap().insert(
            (f.org_id.clone(), card_err_id.clone()),
            PendingInboxApprovalEntry {
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a.clone(),
                tx: tx1,
            },
        );
        *engine.test_fail_renew_lease_remaining.lock().unwrap() = 5;
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &rec_err)
                .await,
            CommsApprovalDeliveryOutcome::Delivered
        );
        assert!(matches!(
            rx1.try_recv(),
            Ok(ChatApprovalDecision::Rejected { resolution, .. }) if resolution == "cancelled"
        ));
        *engine.test_fail_renew_lease_remaining.lock().unwrap() = 0;
        // Replay agrees with first call (`Delivered` / `Some(true)`).
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &rec_err)
                .await,
            CommsApprovalDeliveryOutcome::Delivered
        );
        assert_eq!(
            engine
                .on_decision_card_resolved(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    &rec_err,
                )
                .await,
            Some(true)
        );

        // 2. Explicit owner rejection hitting lease loss (`Ok(false)`) also returns `Delivered`
        //    on both first call and subsequent replay.
        f.backend
            .complete_comms_turn(&CompleteCommsTurnInput {
                org_id: f.org_id.clone(),
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                status: CommsTurnStatus::Failed,
                error_message: Some("lease lost".to_string()),
            })
            .await
            .unwrap();
        let card_lost_id = DecisionCardId::new("card_r6_reject_lease_lost").unwrap();
        let mut card_lost = DecisionCard::new(
            card_lost_id.clone(),
            f.org_id.clone(),
            prod_id,
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        card_lost.reject("Declined", "owner-r6").unwrap();
        let rec_lost = DecisionCardRecord {
            card: card_lost,
            created_at: now,
            resolved_at: Some(now),
            inbox_metadata: json!({
                "comms_approval": true,
                "comms_room_id": f.room_id.as_str(),
                "comms_turn_id": f.remote_turn_id.as_str(),
                "comms_agent_id": agent_a.as_str(),
                "resolution_action": "request_changes",
            }),
        };
        let (tx2, mut rx2) = oneshot::channel::<ChatApprovalDecision>();
        engine.pending_inbox_approvals.lock().unwrap().insert(
            (f.org_id.clone(), card_lost_id.clone()),
            PendingInboxApprovalEntry {
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a,
                tx: tx2,
            },
        );
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &rec_lost)
                .await,
            CommsApprovalDeliveryOutcome::Delivered
        );
        assert!(matches!(
            rx2.try_recv(),
            Ok(ChatApprovalDecision::Rejected { resolution, .. }) if resolution == "cancelled"
        ));
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &rec_lost)
                .await,
            CommsApprovalDeliveryOutcome::Delivered
        );
    }

    #[tokio::test]
    async fn round8_local_waiter_delivery_retries_lookup_and_publish_and_returns_delivered() {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new()
            .with_turn_timeout(Duration::from_secs(120))
            .with_approval_timeout(Duration::from_secs(30));
        let agent_a = AgentId::new("agent_wake_a").unwrap();
        let prod_id = ProductId::new("prod_r8_retry").unwrap();
        let now = Utc::now();

        let make_approved_record = |id: &str| {
            let card_id = DecisionCardId::new(id).unwrap();
            let mut card = DecisionCard::new(
                card_id.clone(),
                f.org_id.clone(),
                prod_id.clone(),
                "Approve guarded command",
                DecisionCardKind::PlanActionApproval {
                    summary: "Run guarded command".to_string(),
                    action: ActionType::RunTests,
                    target_environment: None,
                    repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
                },
            )
            .unwrap();
            card.approve_plan_action(None, "owner-r8").unwrap();
            let record = DecisionCardRecord {
                card,
                created_at: now,
                resolved_at: Some(now),
                inbox_metadata: json!({
                    "comms_approval": true,
                    "comms_room_id": f.room_id.as_str(),
                    "comms_turn_id": f.remote_turn_id.as_str(),
                    "comms_agent_id": agent_a.as_str(),
                    "resolution_action": "accept",
                }),
            };
            (card_id, record)
        };

        // 1. Transient error on BOTH first lookup and first publish retries and persists
        //    `approval_resolved(approved)` while returning `Delivered`.
        let (card1_id, rec1) = make_approved_record("card_r8_retry_transient");
        let (tx1, mut rx1) = oneshot::channel::<ChatApprovalDecision>();
        engine.pending_inbox_approvals.lock().unwrap().insert(
            (f.org_id.clone(), card1_id.clone()),
            PendingInboxApprovalEntry {
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a.clone(),
                tx: tx1,
            },
        );
        *engine
            .test_fail_latest_approval_event_remaining
            .lock()
            .unwrap() = 1;
        *engine
            .test_fail_record_approval_resolved_remaining
            .lock()
            .unwrap() = 1;
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &rec1)
                .await,
            CommsApprovalDeliveryOutcome::Delivered
        );
        assert!(matches!(
            rx1.try_recv(),
            Ok(ChatApprovalDecision::Approved { .. })
        ));
        assert_eq!(
            *engine
                .test_fail_latest_approval_event_remaining
                .lock()
                .unwrap(),
            0
        );
        assert_eq!(
            *engine
                .test_fail_record_approval_resolved_remaining
                .lock()
                .unwrap(),
            0
        );
        let latest1 = engine
            .latest_approval_resolved_event_for_card(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                &card1_id,
            )
            .await
            .unwrap()
            .expect("approval_resolved must be persisted after transient lookup/publish retries");
        assert!(latest1.approved);
        assert_eq!(latest1.resolution, "approved");

        // 2. Persistent lookup failure across all 3 attempts after `sent == true` still emits
        //    `approval_resolved` (authoritative sole waiter-claimer) and returns `Delivered`.
        let (card2_id, rec2) = make_approved_record("card_r8_lookup_exhausted");
        let (tx2, mut rx2) = oneshot::channel::<ChatApprovalDecision>();
        engine.pending_inbox_approvals.lock().unwrap().insert(
            (f.org_id.clone(), card2_id.clone()),
            PendingInboxApprovalEntry {
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a.clone(),
                tx: tx2,
            },
        );
        *engine
            .test_fail_latest_approval_event_remaining
            .lock()
            .unwrap() = 5;
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &rec2)
                .await,
            CommsApprovalDeliveryOutcome::Delivered
        );
        assert!(matches!(
            rx2.try_recv(),
            Ok(ChatApprovalDecision::Approved { .. })
        ));
        *engine
            .test_fail_latest_approval_event_remaining
            .lock()
            .unwrap() = 0;
        let latest2 = engine
            .latest_approval_resolved_event_for_card(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                &card2_id,
            )
            .await
            .unwrap()
            .expect("sole waiter-claimer must still persist approval_resolved after lookup errors");
        assert!(latest2.approved);
        assert_eq!(latest2.resolution, "approved");

        // 3. Even if all 3 publish attempts fail after `sent == true`, the turn was already woken
        //    so `handle_comms_approval_card_resolved` must STILL return `Delivered` (never
        //    `DeferredTransient`).
        let (card3_id, rec3) = make_approved_record("card_r8_publish_exhausted");
        let (tx3, mut rx3) = oneshot::channel::<ChatApprovalDecision>();
        engine.pending_inbox_approvals.lock().unwrap().insert(
            (f.org_id.clone(), card3_id.clone()),
            PendingInboxApprovalEntry {
                room_id: f.room_id.clone(),
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a,
                tx: tx3,
            },
        );
        *engine
            .test_fail_record_approval_resolved_remaining
            .lock()
            .unwrap() = 5;
        assert_eq!(
            engine
                .handle_comms_approval_card_resolved(&f.owner, &rec3)
                .await,
            CommsApprovalDeliveryOutcome::Delivered
        );
        assert!(matches!(
            rx3.try_recv(),
            Ok(ChatApprovalDecision::Approved { .. })
        ));
        *engine
            .test_fail_record_approval_resolved_remaining
            .lock()
            .unwrap() = 0;
    }

    #[tokio::test]
    async fn round8_stale_turn_recovery_cancels_approved_card_without_event_and_finish_turn_cleans_pending()
     {
        let f = setup_wake_test_fixture(true).await;
        let non_owner_engine = CommsRuntimeEngine::new();
        let recovery_engine = CommsRuntimeEngine::new();
        let agent_a = AgentId::new("agent_wake_a").unwrap();

        let prod_id = ProductId::new("prod_r8_recovery").unwrap();
        let product = dispatch_core::Product::new(
            prod_id.clone(),
            f.org_id.clone(),
            "Core Product",
            "core-product-r8-recovery",
            "Core product for stale-turn approval recovery tests",
            dispatch_core::ProductStatus::Active,
        )
        .unwrap();
        let policy = dispatch_core::ProductPolicy {
            org_id: f.org_id.clone(),
            product_id: prod_id.clone(),
            scope: dispatch_core::PolicyScope::new(vec![], vec![], vec![]).unwrap(),
            execution_guardrails: dispatch_core::ExecutionGuardrails::default(),
            project_guardrails: dispatch_core::ProjectGuardrails::default(),
        };
        f.backend
            .create_product_with_policy(&product, &policy, &[])
            .await
            .unwrap();

        // 1. Simulate owning replica emitting `approval_requested`, non-owning replica approving
        //    the Inbox card (`PendingOwnerReconcile`, no `approval_resolved` event persisted),
        //    and owning replica crashing before reconciliation.
        let card_id = DecisionCardId::new("card_r8_approved_before_crash").unwrap();
        let card = DecisionCard::new(
            card_id.clone(),
            f.org_id.clone(),
            prod_id.clone(),
            "Approve guarded command",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        f.backend
            .create_decision_card_with_metadata(
                &card,
                &json!({
                    "source": "agent_comms_room",
                    "comms_approval": true,
                    "comms_room_id": f.room_id.as_str(),
                    "comms_turn_id": f.remote_turn_id.as_str(),
                    "comms_agent_id": agent_a.as_str(),
                }),
            )
            .await
            .unwrap();
        non_owner_engine
            .record_and_publish_event(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                Some(f.remote_turn_id.clone()),
                "approval_requested",
                json!({
                    "turn_id": f.remote_turn_id,
                    "target_agent_id": agent_a,
                    "decision_card_id": card_id,
                    "action": ActionType::RunTests,
                    "summary": "Run guarded command",
                    "backed_by_inbox": true,
                }),
            )
            .await
            .unwrap();
        let resolved_card = f
            .backend
            .resolve_decision_card_atomic(
                &f.org_id,
                &card_id,
                &ResolveDecisionCardInput {
                    action: InboxResolutionAction::Accept,
                    selected_option: None,
                    note: None,
                    terminal_outcome: None,
                    operator_id: "owner-r8".to_string(),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            non_owner_engine
                .handle_comms_approval_card_resolved(&f.owner, &resolved_card.record)
                .await,
            CommsApprovalDeliveryOutcome::PendingOwnerReconcile
        );
        assert!(
            recovery_engine
                .latest_approval_resolved_event_for_card(
                    f.backend.as_ref(),
                    &f.org_id,
                    &f.room_id,
                    &card_id,
                )
                .await
                .unwrap()
                .is_none(),
            "non-owning PendingOwnerReconcile must not have written approval_resolved"
        );

        let recovered = recovery_engine
            .recover_stale_turns(&f.owner, &f.auth, &f.ai_service, &f.chat_runtime, &f.hosts)
            .await
            .unwrap();
        assert_eq!(recovered, 1);

        let latest = recovery_engine
            .latest_approval_resolved_event_for_card(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                &card_id,
            )
            .await
            .unwrap()
            .expect("stale-turn recovery must emit approval_resolved(cancelled) for orphaned approved card");
        assert!(!latest.approved);
        assert_eq!(latest.resolution, "cancelled");
        assert_eq!(
            latest.reason.as_deref(),
            Some("comms turn failed before approval delivery")
        );

        // 2. Verify `finish_turn` with `CommsTurnStatus::Completed` cancels any stray `Pending`
        //    Inbox card for the turn without emitting `cancelled` for an already-approved card
        //    that has no `approval_resolved` event.
        let f2 = setup_wake_test_fixture(true).await;
        f2.backend
            .create_product_with_policy(&product, &policy, &[])
            .await
            .unwrap();
        let running_turn = f2
            .backend
            .list_comms_turns(&f2.org_id, &f2.room_id)
            .await
            .unwrap()
            .into_iter()
            .find(|t| t.id == f2.remote_turn_id)
            .expect("running turn exists");

        let pending_card_id = DecisionCardId::new("card_r8_completed_pending").unwrap();
        let pending_card = DecisionCard::new(
            pending_card_id.clone(),
            f2.org_id.clone(),
            prod_id.clone(),
            "Stray pending approval",
            DecisionCardKind::PlanActionApproval {
                summary: "Stray pending command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        f2.backend
            .create_decision_card_with_metadata(
                &pending_card,
                &json!({
                    "source": "agent_comms_room",
                    "comms_approval": true,
                    "comms_room_id": f2.room_id.as_str(),
                    "comms_turn_id": running_turn.id.as_str(),
                    "comms_agent_id": agent_a.as_str(),
                }),
            )
            .await
            .unwrap();

        let approved_done_card_id = DecisionCardId::new("card_r8_completed_approved").unwrap();
        recovery_engine
            .record_and_publish_event(
                f2.backend.as_ref(),
                &f2.org_id,
                &f2.room_id,
                Some(running_turn.id.clone()),
                "approval_requested",
                json!({
                    "turn_id": running_turn.id,
                    "target_agent_id": agent_a,
                    "decision_card_id": approved_done_card_id,
                    "action": ActionType::RunTests,
                    "summary": "Already-handled command",
                    "backed_by_inbox": true,
                }),
            )
            .await
            .unwrap();

        recovery_engine
            .finish_turn(
                f2.backend.as_ref(),
                &f2.ai_service,
                &f2.org_id,
                &f2.room_id,
                &running_turn,
                CommsTurnStatus::Completed,
                None,
                "turn_completed",
            )
            .await;

        let pending_after = f2
            .backend
            .get_decision_card_record(&f2.org_id, &pending_card_id)
            .await
            .unwrap()
            .expect("pending card exists");
        assert!(
            !pending_after.card.is_pending(),
            "finish_turn(Completed) must cancel any orphaned Pending Inbox card"
        );
        let pending_ev = recovery_engine
            .latest_approval_resolved_event_for_card(
                f2.backend.as_ref(),
                &f2.org_id,
                &f2.room_id,
                &pending_card_id,
            )
            .await
            .unwrap()
            .expect(
                "finish_turn(Completed) must emit approval_resolved(cancelled) for pending card",
            );
        assert!(!pending_ev.approved);
        assert_eq!(pending_ev.resolution, "cancelled");
        assert!(
            recovery_engine
                .latest_approval_resolved_event_for_card(
                    f2.backend.as_ref(),
                    &f2.org_id,
                    &f2.room_id,
                    &approved_done_card_id,
                )
                .await
                .unwrap()
                .is_none(),
            "finish_turn(Completed) must NOT emit cancelled for non-pending approval_requested events"
        );
    }

    #[tokio::test]
    async fn round9_turn_events_by_type_finish_turn_scope_and_retry_recheck() {
        let f = setup_wake_test_fixture(true).await;
        let engine = CommsRuntimeEngine::new();
        let agent_a = AgentId::new("agent_wake_a").unwrap();
        let other_turn_id = RoomTurnId::new("turn_r9_other").unwrap();

        let prod_id = ProductId::new("prod_r9_checks").unwrap();
        let product = dispatch_core::Product::new(
            prod_id.clone(),
            f.org_id.clone(),
            "Core Product",
            "core-product-r9-checks",
            "Core product for round 9 approval checks",
            dispatch_core::ProductStatus::Active,
        )
        .unwrap();
        let policy = dispatch_core::ProductPolicy {
            org_id: f.org_id.clone(),
            product_id: prod_id.clone(),
            scope: dispatch_core::PolicyScope::new(vec![], vec![], vec![]).unwrap(),
            execution_guardrails: dispatch_core::ExecutionGuardrails::default(),
            project_guardrails: dispatch_core::ProjectGuardrails::default(),
        };
        f.backend
            .create_product_with_policy(&product, &policy, &[])
            .await
            .unwrap();

        // 1. Verify `list_comms_turn_events_by_type` scopes strictly by turn_id + event_type
        //    in ascending seq order, ignoring other turns, room-level events, and other types.
        let card_1 = DecisionCardId::new("card_r9_turn_ev_1").unwrap();
        let card_2 = DecisionCardId::new("card_r9_turn_ev_2").unwrap();
        let other_card = DecisionCardId::new("card_r9_other_turn").unwrap();
        engine
            .record_and_publish_event(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                Some(f.remote_turn_id.clone()),
                "approval_requested",
                json!({ "decision_card_id": card_1 }),
            )
            .await
            .unwrap();
        engine
            .record_and_publish_event(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                Some(f.remote_turn_id.clone()),
                "delta_text",
                json!({ "text": "hello" }),
            )
            .await
            .unwrap();
        engine
            .record_and_publish_event(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                None,
                "approval_requested",
                json!({ "decision_card_id": "card_r9_room_level" }),
            )
            .await
            .unwrap();
        engine
            .record_and_publish_event(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                Some(other_turn_id),
                "approval_requested",
                json!({ "decision_card_id": other_card }),
            )
            .await
            .unwrap();
        engine
            .record_and_publish_event(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                Some(f.remote_turn_id.clone()),
                "approval_requested",
                json!({ "decision_card_id": card_2 }),
            )
            .await
            .unwrap();

        let filtered = f
            .backend
            .list_comms_turn_events_by_type(
                &f.org_id,
                &f.room_id,
                &f.remote_turn_id,
                "approval_requested",
            )
            .await
            .unwrap();
        assert_eq!(filtered.len(), 2);
        assert!(filtered[0].seq < filtered[1].seq);
        assert_eq!(
            filtered[0]
                .payload_json
                .get("decision_card_id")
                .and_then(Value::as_str),
            Some(card_1.as_str())
        );
        assert_eq!(
            filtered[1]
                .payload_json
                .get("decision_card_id")
                .and_then(Value::as_str),
            Some(card_2.as_str())
        );

        // 2. Verify local `finish_turn` with non-Completed status (Failed) cancels still-Pending
        //    Inbox cards without reconciling unresolved `approval_requested` events.
        let running_turn = f
            .backend
            .list_comms_turns(&f.org_id, &f.room_id)
            .await
            .unwrap()
            .into_iter()
            .find(|t| t.id == f.remote_turn_id)
            .expect("running turn exists");
        let pending_card_id = DecisionCardId::new("card_r9_failed_pending").unwrap();
        let pending_card = DecisionCard::new(
            pending_card_id.clone(),
            f.org_id.clone(),
            prod_id.clone(),
            "Pending card during failed turn",
            DecisionCardKind::PlanActionApproval {
                summary: "Run guarded command".to_string(),
                action: ActionType::RunTests,
                target_environment: None,
                repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
            },
        )
        .unwrap();
        f.backend
            .create_decision_card_with_metadata(
                &pending_card,
                &json!({
                    "source": "agent_comms_room",
                    "comms_approval": true,
                    "comms_room_id": f.room_id.as_str(),
                    "comms_turn_id": running_turn.id.as_str(),
                    "comms_agent_id": agent_a.as_str(),
                }),
            )
            .await
            .unwrap();

        engine
            .finish_turn(
                f.backend.as_ref(),
                &f.ai_service,
                &f.org_id,
                &f.room_id,
                &running_turn,
                CommsTurnStatus::Failed,
                Some("runtime error".to_string()),
                "turn_failed",
            )
            .await;

        let pending_after = f
            .backend
            .get_decision_card_record(&f.org_id, &pending_card_id)
            .await
            .unwrap()
            .expect("pending card exists");
        assert!(
            !pending_after.card.is_pending(),
            "finish_turn(Failed) must still cancel orphaned Pending Inbox cards"
        );
        assert!(
            engine
                .latest_approval_resolved_event_for_card(
                    f.backend.as_ref(),
                    &f.org_id,
                    &f.room_id,
                    &pending_card_id,
                )
                .await
                .unwrap()
                .is_some(),
            "finish_turn(Failed) must emit approval_resolved(cancelled) for cancelled Pending card"
        );
        assert!(
            engine
                .latest_approval_resolved_event_for_card(
                    f.backend.as_ref(),
                    &f.org_id,
                    &f.room_id,
                    &card_1,
                )
                .await
                .unwrap()
                .is_none(),
            "local finish_turn(Failed) must NOT emit cancelled for non-pending approval_requested events"
        );

        // 3. Verify `record_approval_resolved_with_retry` re-checks latest persisted event on
        //    retry (`attempt > 0`) so a post-commit ack drop never inserts a duplicate row.
        let dup_card_id = DecisionCardId::new("card_r9_commit_ack_drop").unwrap();
        *engine
            .test_fail_after_commit_approval_resolved_remaining
            .lock()
            .unwrap() = 1;
        let emitted = engine
            .record_approval_resolved_with_retry(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                Some(running_turn.id.clone()),
                Some(agent_a.clone()),
                &dup_card_id,
                true,
                "approved",
                None,
                true,
                false,
            )
            .await;
        assert!(
            !emitted,
            "retry iteration must skip re-emitting once the committed row is observed"
        );
        let resolved_rows: Vec<_> = f
            .backend
            .list_comms_turn_events_by_type(
                &f.org_id,
                &f.room_id,
                &running_turn.id,
                "approval_resolved",
            )
            .await
            .unwrap()
            .into_iter()
            .filter(|ev| {
                ev.payload_json
                    .get("decision_card_id")
                    .and_then(Value::as_str)
                    == Some(dup_card_id.as_str())
            })
            .collect();
        assert_eq!(
            resolved_rows.len(),
            1,
            "commit-ack drop must not produce duplicate approval_resolved rows"
        );

        // Also verify `supersede_approved = true` still retries and supersedes an `approved = true`
        // row after a pre-commit publish error, then stops if the cancel commits with an ack drop.
        *engine
            .test_fail_record_approval_resolved_remaining
            .lock()
            .unwrap() = 1;
        *engine
            .test_fail_after_commit_approval_resolved_remaining
            .lock()
            .unwrap() = 1;
        let _ = engine
            .record_approval_resolved_with_retry(
                f.backend.as_ref(),
                &f.org_id,
                &f.room_id,
                Some(running_turn.id.clone()),
                Some(agent_a),
                &dup_card_id,
                false,
                "cancelled",
                Some("superseded after failure".to_string()),
                true,
                true,
            )
            .await;
        let resolved_rows_after: Vec<_> = f
            .backend
            .list_comms_turn_events_by_type(
                &f.org_id,
                &f.room_id,
                &running_turn.id,
                "approval_resolved",
            )
            .await
            .unwrap()
            .into_iter()
            .filter(|ev| {
                ev.payload_json
                    .get("decision_card_id")
                    .and_then(Value::as_str)
                    == Some(dup_card_id.as_str())
            })
            .collect();
        assert_eq!(
            resolved_rows_after.len(),
            2,
            "supersede_approved must emit exactly one superseding cancelled row without duplicating on ack drop"
        );
        assert_eq!(
            resolved_rows_after[1]
                .payload_json
                .get("resolution")
                .and_then(Value::as_str),
            Some("cancelled")
        );
    }

    #[tokio::test]
    async fn cross_replica_resolve_room_approval_rejects_paused_or_closed_room_and_never_accepts_card()
     {
        for target_status in [CommsRoomStatus::Paused, CommsRoomStatus::Closed] {
            let f = setup_wake_test_fixture(true).await;
            let engine = CommsRuntimeEngine::new();
            let agent_a = AgentId::new("agent_wake_a").unwrap();

            let prod_id = ProductId::new("prod_xrep_inactive_room").unwrap();
            let product = dispatch_core::Product::new(
                prod_id.clone(),
                f.org_id.clone(),
                "Core Product",
                "core-product",
                "Core product for cross-replica room status approval tests",
                dispatch_core::ProductStatus::Active,
            )
            .unwrap();
            let policy = dispatch_core::ProductPolicy {
                org_id: f.org_id.clone(),
                product_id: prod_id.clone(),
                scope: dispatch_core::PolicyScope::new(vec![], vec![], vec![]).unwrap(),
                execution_guardrails: dispatch_core::ExecutionGuardrails::default(),
                project_guardrails: dispatch_core::ProjectGuardrails::default(),
            };
            f.backend
                .create_product_with_policy(&product, &policy, &[])
                .await
                .unwrap();

            let card_id = DecisionCardId::new("card_xrep_room_non_active").unwrap();
            let card = DecisionCard::new(
                card_id.clone(),
                f.org_id.clone(),
                prod_id.clone(),
                "Approve guarded command",
                DecisionCardKind::PlanActionApproval {
                    summary: "Run guarded command".to_string(),
                    action: ActionType::RunTests,
                    target_environment: None,
                    repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
                },
            )
            .unwrap();
            f.backend
                .create_decision_card_with_metadata(
                    &card,
                    &json!({
                        "comms_approval": true,
                        "comms_room_id": f.room_id.as_str(),
                        "comms_turn_id": f.remote_turn_id.as_str(),
                        "comms_agent_id": agent_a.as_str(),
                    }),
                )
                .await
                .unwrap();

            // Leave `f.remote_turn_id` in `Running` status with NO local waiter on this replica,
            // and transition the parent room to `Paused` or `Closed`.
            f.backend
                .pause_comms_room(
                    &f.org_id,
                    &f.room_id,
                    target_status,
                    "room paused or closed on another replica",
                    None,
                )
                .await
                .unwrap()
                .expect("room exists");

            let principal = OwnerPrincipal {
                session_id: "sess_owner_xrep_room".to_string(),
                subject: "owner-xrep-room".to_string(),
                email: Some("owner@example.com".to_string()),
                name: Some("Owner".to_string()),
                kind: crate::auth::SessionKind::WebCookie,
                expires_at: Utc::now() + ChronoDuration::hours(1),
            };

            let resolve_res = engine
                .resolve_room_approval(
                    &f.owner,
                    &f.auth,
                    &f.ai_service,
                    &f.chat_runtime,
                    &f.hosts,
                    &principal,
                    Some(f.org_id.as_str()),
                    &f.room_id,
                    &card_id,
                    ResolveCommsApprovalRequest {
                        approve: true,
                        note: None,
                    },
                )
                .await;
            assert!(
                matches!(resolve_res, Err(OwnerError::Conflict(_))),
                "cross-replica resolve_room_approval(approve: true) must return Conflict when room is {target_status:?}, got: {resolve_res:?}"
            );

            // The Inbox card must never be marked Accepted and must be cleanly cancelled.
            let stored_card = f
                .backend
                .get_decision_card_record(&f.org_id, &card_id)
                .await
                .unwrap()
                .expect("card exists");
            assert!(
                !stored_card.card.is_pending(),
                "pending inbox card should be cancelled when room is {target_status:?}"
            );
            assert!(
                !matches!(
                    stored_card.card.resolution().map(|r| &r.resolution),
                    Some(DecisionResolution::Approved { .. })
                        | Some(DecisionResolution::ExactPlanApproved { .. })
                ),
                "inbox card must NOT be marked Approved when room is {target_status:?}: {:?}",
                stored_card.card.resolution()
            );

            // Also verify `handle_comms_approval_card_resolved` on the cross-replica path treats
            // a non-active room as `TurnInactive` (recording `cancelled` instead of
            // `PendingOwnerReconcile`) even if the linked turn is still `Running`.
            let card2_id = DecisionCardId::new("card_xrep_room_non_active_direct").unwrap();
            let card2 = DecisionCard::new(
                card2_id.clone(),
                f.org_id.clone(),
                prod_id,
                "Approve guarded command direct",
                DecisionCardKind::PlanActionApproval {
                    summary: "Run guarded command direct".to_string(),
                    action: ActionType::RunTests,
                    target_environment: None,
                    repository: Some(RepoIdentifier::parse("acme/core").unwrap()),
                },
            )
            .unwrap();
            f.backend
                .create_decision_card_with_metadata(
                    &card2,
                    &json!({
                        "comms_approval": true,
                        "comms_room_id": f.room_id.as_str(),
                        "comms_turn_id": f.remote_turn_id.as_str(),
                        "comms_agent_id": agent_a.as_str(),
                    }),
                )
                .await
                .unwrap();
            f.owner
                .resolve_inbox_card(
                    &principal,
                    Some(f.org_id.as_str()),
                    &card2_id,
                    ResolveInboxCardRequest {
                        action: InboxResolutionAction::Accept,
                        selected_option: None,
                        note: None,
                        terminal_outcome: None,
                    },
                )
                .await
                .unwrap();
            let accepted_rec = f
                .backend
                .get_decision_card_record(&f.org_id, &card2_id)
                .await
                .unwrap()
                .expect("accepted card2 exists");
            let outcome = engine
                .handle_comms_approval_card_resolved(&f.owner, &accepted_rec)
                .await;
            assert_eq!(
                outcome,
                CommsApprovalDeliveryOutcome::TurnInactive,
                "cross-replica handle_comms_approval_card_resolved must return TurnInactive when room is {target_status:?}"
            );
            let latest_ev = engine
                .latest_approval_resolved_event_for_card(
                    f.backend.as_ref(),
                    &f.org_id,
                    &f.room_id,
                    &card2_id,
                )
                .await
                .unwrap()
                .expect("cancelled approval_resolved event must be recorded");
            assert!(!latest_ev.approved);
            assert_eq!(latest_ev.resolution, "cancelled");
        }
    }

    #[tokio::test]
    async fn comms_room_approval_bridge_renews_worker_token_during_wait_and_on_resume_without_reviving_revoked()
     {
        let f = setup_wake_test_fixture(true).await;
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

        let agent_a = AgentId::new("ag_a").unwrap();
        let issued = auth
            .issue_comms_turn_worker_token(
                f.org_id.clone(),
                agent_a.clone(),
                f.room_id.clone(),
                f.remote_turn_id.clone(),
                Some("comms-approval-renew".to_string()),
                Some(EPHEMERAL_COMMS_MCP_TOKEN_TTL_SECS),
            )
            .await
            .expect("issue comms worker token");
        let initial_expires_at = issued.record.expires_at;
        let token_id = issued.record.token_id.clone();

        let room = f
            .backend
            .get_comms_room(&f.org_id, &f.room_id)
            .await
            .unwrap()
            .expect("room exists");
        let engine = CommsRuntimeEngine::new();
        let token_id_slot = Arc::new(StdMutex::new(Some(token_id.clone())));
        let bridge = CommsRoomApprovalBridge {
            engine: engine.clone(),
            backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
            auth: auth.clone(),
            ai_service: f.ai_service.clone(),
            org_id: f.org_id.clone(),
            room,
            turn_id: f.remote_turn_id.clone(),
            target_agent_id: agent_a,
            approval_timeout: Some(Duration::from_millis(120)),
            interrupt_flag: Arc::new(AtomicBool::new(false)),
            interrupt_reason: Arc::new(StdMutex::new(None)),
            token_id_slot: Arc::clone(&token_id_slot),
        };

        // 1. Advance clock into the approval wait and verify the heartbeat tick extends the token.
        *clock_now.lock().unwrap() = base + ChronoDuration::seconds(600);
        let stop_tx = bridge.spawn_lease_and_reconcile_heartbeat(None);
        let mut extended_by_heartbeat = false;
        for _ in 0..40 {
            if let Some(rec) = auth.worker_tokens().find_by_id(&token_id).await.unwrap()
                && rec.expires_at > initial_expires_at
            {
                extended_by_heartbeat = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let _ = stop_tx.send(());
        assert!(
            extended_by_heartbeat,
            "CommsRoomApprovalBridge heartbeat must extend active worker token expiry while awaiting approval"
        );

        // 2. Advance clock past the initial 900s TTL (+1000s) and verify `on_approval_wait_finished`
        //    renews the token again and the bearer token still authenticates cleanly!
        *clock_now.lock().unwrap() = base + ChronoDuration::seconds(1000);
        assert!(
            bridge.on_approval_wait_finished().await,
            "on_approval_wait_finished should succeed on active turn"
        );
        let authed = auth
            .authenticate_worker_token(issued.bearer_token.expose())
            .await
            .expect("worker token must remain valid past initial TTL after approval wait renewal");
        assert_eq!(authed.token_id, token_id);
        assert_eq!(
            authed.expires_at,
            base + ChronoDuration::seconds(1000 + EPHEMERAL_COMMS_MCP_TOKEN_TTL_SECS)
        );

        // 3. Revoke the token (e.g. turn interrupted/completed) and verify renewal NEVER revives it.
        assert!(auth.revoke_worker_token(&token_id).await.unwrap());
        *clock_now.lock().unwrap() = base + ChronoDuration::seconds(1200);
        assert!(bridge.on_approval_wait_finished().await);
        let after_revoke = auth
            .worker_tokens()
            .find_by_id(&token_id)
            .await
            .unwrap()
            .expect("revoked record retained");
        assert!(after_revoke.revoked_at.is_some());
        assert!(matches!(
            auth.authenticate_worker_token(issued.bearer_token.expose())
                .await,
            Err(crate::auth::AuthError::Unauthorized)
        ));
    }

    #[tokio::test]
    async fn comms_room_approval_bridge_retries_worker_token_renewal_on_transient_errors() {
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

        let f = setup_wake_test_fixture(true).await;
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

        let agent_a = AgentId::new("ag_a").unwrap();
        let issued = auth
            .issue_comms_turn_worker_token(
                f.org_id.clone(),
                agent_a.clone(),
                f.room_id.clone(),
                f.remote_turn_id.clone(),
                Some("comms-approval-retry".to_string()),
                Some(EPHEMERAL_COMMS_MCP_TOKEN_TTL_SECS),
            )
            .await
            .unwrap();
        let token_id = issued.record.token_id.clone();

        let room = f
            .backend
            .get_comms_room(&f.org_id, &f.room_id)
            .await
            .unwrap()
            .unwrap();
        let bridge = CommsRoomApprovalBridge {
            engine: CommsRuntimeEngine::new(),
            backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
            auth: auth.clone(),
            ai_service: f.ai_service.clone(),
            org_id: f.org_id.clone(),
            room,
            turn_id: f.remote_turn_id.clone(),
            target_agent_id: agent_a,
            approval_timeout: Some(Duration::from_millis(120)),
            interrupt_flag: Arc::new(AtomicBool::new(false)),
            interrupt_reason: Arc::new(StdMutex::new(None)),
            token_id_slot: Arc::new(StdMutex::new(Some(token_id))),
        };

        *clock_now.lock().unwrap() = base + ChronoDuration::seconds(1000);
        assert!(bridge.on_approval_wait_finished().await);
        assert_eq!(
            store.extend_calls.load(Ordering::SeqCst),
            3,
            "renew_active_worker_token must retry transient failures up to 3 attempts"
        );
        let authed = auth
            .authenticate_worker_token(issued.bearer_token.expose())
            .await
            .expect("comms worker token must be renewed once 3rd retry succeeds");
        assert_eq!(
            authed.expires_at,
            base + ChronoDuration::seconds(1000 + EPHEMERAL_COMMS_MCP_TOKEN_TTL_SECS)
        );
    }

    #[tokio::test]
    async fn remote_comms_approval_lease_loss_delivers_response_and_cancel_ack_without_deadlocking_on_interrupt()
     {
        use crate::hosts::protocol::{
            HostRpcRequest, HostRpcResponse, HostRpcResult, InstalledRuntimesSummary,
            RemoteCancelApprovalOutcome, RemoteTurnOutput, TunnelFrame,
        };
        use crate::hosts::registry::{HostRegistry, LiveHostMetadata};
        use crate::hosts::remote_provider::{RemoteHostHarnessProvider, RemoteHostProviderConfig};
        use dispatch_core::HostId;

        // Scenario A: Normal owner approval resolution while turn lease is lost on a remote comms
        // turn. Even when the remote host does NOT answer `TurnInterrupt` RPCs until after
        // receiving `TurnApprovalResponse`, the downgraded `TurnApprovalResponse` must arrive
        // immediately without blocking on the 15s `TurnInterrupt` RPC timeout.
        {
            let f = setup_wake_test_fixture(true).await;
            let engine = CommsRuntimeEngine::new()
                .with_turn_timeout(Duration::from_secs(30))
                .with_approval_timeout(Duration::from_secs(10));
            let registry = HostRegistry::new();
            let host_id = HostId::new("host_comms_lease_loss_normal").unwrap();
            let now = Utc::now();
            let mut registered = registry.register_connection(
                host_id.clone(),
                LiveHostMetadata {
                    org_id: f.org_id.clone(),
                    hostname: Some("worker-normal".to_string()),
                    os: Some("linux".to_string()),
                    arch: Some("x86_64".to_string()),
                    daemon_version: Some("0.1.0".to_string()),
                    installed_runtimes: InstalledRuntimesSummary::default(),
                    supports_native_compact_rpc: Some(true),
                    connected_at: now,
                    last_seen_at: now,
                },
            );
            let conn_id = registered.connection_id;

            let provider = RemoteHostHarnessProvider::new(
                RemoteHostProviderConfig {
                    host_id: host_id.clone(),
                    host_name: "Worker Normal".to_string(),
                    agent_id: AgentId::new("agent_worker_normal").unwrap(),
                    runtime_kind: RuntimeKind::Codex,
                    mode: "managed_local".to_string(),
                    binary_path: None,
                    ws_url: None,
                    api_base_url: None,
                    api_secret: None,
                },
                registry.clone(),
            );

            let agent_a = AgentId::new("agent_wake_a").unwrap();
            let room = f
                .backend
                .get_comms_room(&f.org_id, &f.room_id)
                .await
                .unwrap()
                .expect("room exists");
            let interrupt_flag = Arc::new(AtomicBool::new(false));
            let interrupt_reason = Arc::new(StdMutex::new(None));
            let cancel_notify = Arc::new(Notify::new());
            let wait_notify = Arc::new(Notify::new());
            let token_id_slot = Arc::new(StdMutex::new(None));

            let provider_arc: Arc<dyn HarnessProvider> = Arc::new(provider.clone());
            engine.active_turns.lock().unwrap().insert(
                (f.org_id.clone(), f.room_id.clone()),
                ActiveRoomTurnControl {
                    turn_id: f.remote_turn_id.clone(),
                    interrupt_flag: Arc::clone(&interrupt_flag),
                    interrupt_reason: Arc::clone(&interrupt_reason),
                    cancel_notify: Arc::clone(&cancel_notify),
                    wait_notify,
                    token_id: Arc::clone(&token_id_slot),
                    auth: f.auth.clone(),
                    provider: Some(Arc::clone(&provider_arc)),
                    backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
                    ai_service: f.ai_service.clone(),
                    performed_room_action: Arc::new(AtomicBool::new(false)),
                },
            );

            let bridge: Arc<dyn ChatApprovalBridge> = Arc::new(CommsRoomApprovalBridge {
                engine: engine.clone(),
                backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
                auth: f.auth.clone(),
                ai_service: f.ai_service.clone(),
                org_id: f.org_id.clone(),
                room,
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a.clone(),
                approval_timeout: Some(Duration::from_secs(10)),
                interrupt_flag: Arc::clone(&interrupt_flag),
                interrupt_reason: Arc::clone(&interrupt_reason),
                token_id_slot,
            });

            let chat_sid = ChatSessionId::new(f.room_id.as_str()).unwrap();
            let chat_tid = ChatTurnId::new(f.remote_turn_id.as_str()).unwrap();
            let (event_tx, _event_rx) = mpsc::channel(16);
            let turn_req = ChatProviderTurnRequest {
                org_id: f.org_id.clone(),
                session_id: chat_sid.clone(),
                turn_id: chat_tid.clone(),
                turn_seq: 1,
                agent_id: agent_a,
                agent_name: "Agent A".to_string(),
                agent_role: "Lead".to_string(),
                model: None,
                profile: None,
                prompt: "run guarded tool".to_string(),
                workspace_context: String::new(),
                history: Vec::new(),
                effective_autonomy: ChatAutonomyMode::ApprovalRequired,
                working_directory: None,
                repository: None,
                base_ref: None,
                existing_handle: None,
                mcp_bridge: None,
                timeout: Duration::from_secs(30),
                approval_bridge: Some(bridge),
                approval_timeout: Some(Duration::from_secs(10)),
            };

            let cancel_for_turn = Arc::clone(&cancel_notify);
            let reason_for_turn = Arc::clone(&interrupt_reason);
            let provider_for_turn = Arc::clone(&provider_arc);
            let turn_handle = tokio::spawn(async move {
                let cancelled = cancel_for_turn.notified();
                tokio::pin!(cancelled);
                cancelled.as_mut().enable();
                tokio::select! {
                    biased;
                    _ = &mut cancelled => {
                        let reason = reason_for_turn
                            .lock()
                            .unwrap()
                            .clone()
                            .unwrap_or_else(|| "Interrupted".to_string());
                        let _ = provider_for_turn
                            .interrupt_turn(&chat_sid, &chat_tid, &reason)
                            .await;
                    }
                    _ = provider_for_turn.run_turn(turn_req, event_tx) => {}
                }
            });

            let turn_start_req_id =
                match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
                    .await
                    .expect("expected TurnStart")
                    .expect("outbound open")
                {
                    TunnelFrame::RpcRequest { request_id, .. } => request_id,
                    other => panic!("expected RpcRequest(TurnStart), got {other:?}"),
                };

            registry
                .handle_inbound_frame(
                    &host_id,
                    conn_id,
                    TunnelFrame::TurnApprovalRequest {
                        turn_id: ChatTurnId::new(f.remote_turn_id.as_str()).unwrap(),
                        approval_id: "happr_deadlock_normal".to_string(),
                        action: ActionType::RunTests,
                        summary: "Run tests".to_string(),
                        repository: None,
                    },
                )
                .await;

            let card_id =
                match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
                    .await
                    .expect("expected TurnApprovalRegistered")
                    .expect("outbound open")
                {
                    TunnelFrame::TurnApprovalRegistered {
                        approval_id,
                        decision_card_id,
                    } => {
                        assert_eq!(approval_id, "happr_deadlock_normal");
                        decision_card_id.expect("registered card_id")
                    }
                    other => panic!("expected TurnApprovalRegistered, got {other:?}"),
                };

            // Simulate lease loss right before the owner's decision wakes the waiter.
            f.backend
                .complete_comms_turn(&CompleteCommsTurnInput {
                    org_id: f.org_id.clone(),
                    room_id: f.room_id.clone(),
                    turn_id: f.remote_turn_id.clone(),
                    status: CommsTurnStatus::Failed,
                    error_message: Some("lease expired on remote turn".to_string()),
                })
                .await
                .unwrap();

            let tx = {
                let mut map = engine.pending_room_approvals.lock().unwrap();
                let entry = map
                    .get_mut(&(f.org_id.clone(), f.room_id.clone(), card_id.clone()))
                    .expect("room approval entry registered");
                entry.waiter_claimed_by_owner = true;
                match std::mem::replace(&mut entry.state, RoomApprovalState::Resolved) {
                    RoomApprovalState::Pending { tx } => tx,
                    _ => panic!("expected Pending room approval"),
                }
            };
            let _ = tx.send(ChatApprovalDecision::Approved {
                decision_card_id: card_id.clone(),
                resolution: "approved".to_string(),
            });

            // Intentionally hold all `TurnInterrupt` RPC requests unanswered until AFTER the
            // downgraded `TurnApprovalResponse` is received.
            let mut saw_downgraded_response = false;
            let mut interrupt_req_ids = Vec::new();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            while !saw_downgraded_response || interrupt_req_ids.is_empty() {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                assert!(
                    !remaining.is_zero(),
                    "timed out waiting for downgraded TurnApprovalResponse + TurnInterrupt \
                     (saw_downgraded_response={saw_downgraded_response}, interrupts={})",
                    interrupt_req_ids.len()
                );
                let frame = tokio::time::timeout(remaining, registered.outbound_rx.recv())
                    .await
                    .expect("must not deadlock awaiting TurnInterrupt")
                    .expect("outbound open");
                match frame {
                    TunnelFrame::TurnApprovalResponse {
                        approval_id,
                        approved,
                        decision_card_id,
                        resolution,
                        ..
                    } => {
                        assert_eq!(approval_id, "happr_deadlock_normal");
                        assert!(!approved, "lease loss must downgrade Approved to cancelled");
                        assert_eq!(decision_card_id, Some(card_id.clone()));
                        assert_eq!(resolution, "cancelled");
                        saw_downgraded_response = true;
                    }
                    TunnelFrame::RpcRequest {
                        request_id,
                        payload: HostRpcRequest::TurnInterrupt { .. },
                    } => {
                        interrupt_req_ids.push(request_id);
                    }
                    other => panic!("unexpected frame during normal lease-loss test: {other:?}"),
                }
            }
            assert!(
                interrupt_flag.load(Ordering::SeqCst),
                "interrupt_flag must be set synchronously on lease loss"
            );

            // Cleanly reply to held RPCs (and any second TurnInterrupt from select! cancel arm)
            // so spawned tasks finish promptly.
            for req_id in interrupt_req_ids {
                registry
                    .handle_inbound_frame(
                        &host_id,
                        conn_id,
                        TunnelFrame::RpcResponse {
                            request_id: req_id,
                            result: HostRpcResult::Ok {
                                payload: HostRpcResponse::Ack,
                            },
                        },
                    )
                    .await;
            }
            registry
                .handle_inbound_frame(
                    &host_id,
                    conn_id,
                    TunnelFrame::RpcResponse {
                        request_id: turn_start_req_id,
                        result: HostRpcResult::Ok {
                            payload: HostRpcResponse::TurnCompleted {
                                output: RemoteTurnOutput {
                                    new_handle: None,
                                    final_text: None,
                                    model: None,
                                    interrupted: true,
                                },
                            },
                        },
                    },
                )
                .await;
            tokio::pin!(turn_handle);
            let teardown_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                let remaining =
                    teardown_deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                tokio::select! {
                    _ = &mut turn_handle => break,
                    maybe_frame = tokio::time::timeout(remaining, registered.outbound_rx.recv()) => {
                        if let Ok(Some(TunnelFrame::RpcRequest { request_id, payload: HostRpcRequest::TurnInterrupt { .. } })) = maybe_frame {
                            registry
                                .handle_inbound_frame(
                                    &host_id,
                                    conn_id,
                                    TunnelFrame::RpcResponse {
                                        request_id,
                                        result: HostRpcResult::Ok {
                                            payload: HostRpcResponse::Ack,
                                        },
                                    },
                                )
                                .await;
                        }
                    }
                }
            }
        }

        // Scenario B: Post-cancel CAS race (`TurnApprovalCancel(timed_out)` racing with a winning
        // owner approval) while turn lease is lost on a remote comms turn. Both the downgraded
        // `TurnApprovalResponse` (strictly first) and `TurnApprovalCancelAck(AlreadyResolved)`
        // (strictly second) must arrive immediately even while `TurnInterrupt` RPCs remain
        // unanswered.
        {
            let f = setup_wake_test_fixture(true).await;
            let engine = CommsRuntimeEngine::new()
                .with_turn_timeout(Duration::from_secs(30))
                .with_approval_timeout(Duration::from_secs(10));
            let registry = HostRegistry::new();
            let host_id = HostId::new("host_comms_lease_loss_cas").unwrap();
            let now = Utc::now();
            let mut registered = registry.register_connection(
                host_id.clone(),
                LiveHostMetadata {
                    org_id: f.org_id.clone(),
                    hostname: Some("worker-cas".to_string()),
                    os: Some("linux".to_string()),
                    arch: Some("x86_64".to_string()),
                    daemon_version: Some("0.1.0".to_string()),
                    installed_runtimes: InstalledRuntimesSummary::default(),
                    supports_native_compact_rpc: Some(true),
                    connected_at: now,
                    last_seen_at: now,
                },
            );
            let conn_id = registered.connection_id;

            let provider = RemoteHostHarnessProvider::new(
                RemoteHostProviderConfig {
                    host_id: host_id.clone(),
                    host_name: "Worker CAS".to_string(),
                    agent_id: AgentId::new("agent_worker_cas").unwrap(),
                    runtime_kind: RuntimeKind::Codex,
                    mode: "managed_local".to_string(),
                    binary_path: None,
                    ws_url: None,
                    api_base_url: None,
                    api_secret: None,
                },
                registry.clone(),
            );

            let agent_a = AgentId::new("agent_wake_a").unwrap();
            let room = f
                .backend
                .get_comms_room(&f.org_id, &f.room_id)
                .await
                .unwrap()
                .expect("room exists");
            let interrupt_flag = Arc::new(AtomicBool::new(false));
            let interrupt_reason = Arc::new(StdMutex::new(None));
            let cancel_notify = Arc::new(Notify::new());
            let wait_notify = Arc::new(Notify::new());
            let token_id_slot = Arc::new(StdMutex::new(None));

            let provider_arc: Arc<dyn HarnessProvider> = Arc::new(provider.clone());
            engine.active_turns.lock().unwrap().insert(
                (f.org_id.clone(), f.room_id.clone()),
                ActiveRoomTurnControl {
                    turn_id: f.remote_turn_id.clone(),
                    interrupt_flag: Arc::clone(&interrupt_flag),
                    interrupt_reason: Arc::clone(&interrupt_reason),
                    cancel_notify: Arc::clone(&cancel_notify),
                    wait_notify,
                    token_id: Arc::clone(&token_id_slot),
                    auth: f.auth.clone(),
                    provider: Some(Arc::clone(&provider_arc)),
                    backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
                    ai_service: f.ai_service.clone(),
                    performed_room_action: Arc::new(AtomicBool::new(false)),
                },
            );

            let bridge: Arc<dyn ChatApprovalBridge> = Arc::new(CommsRoomApprovalBridge {
                engine: engine.clone(),
                backend: Arc::clone(&f.backend) as Arc<dyn OwnerBackend>,
                auth: f.auth.clone(),
                ai_service: f.ai_service.clone(),
                org_id: f.org_id.clone(),
                room,
                turn_id: f.remote_turn_id.clone(),
                target_agent_id: agent_a.clone(),
                approval_timeout: Some(Duration::from_secs(10)),
                interrupt_flag: Arc::clone(&interrupt_flag),
                interrupt_reason: Arc::clone(&interrupt_reason),
                token_id_slot,
            });

            let chat_sid = ChatSessionId::new(f.room_id.as_str()).unwrap();
            let chat_tid = ChatTurnId::new(f.remote_turn_id.as_str()).unwrap();
            let (event_tx, _event_rx) = mpsc::channel(16);
            let turn_req = ChatProviderTurnRequest {
                org_id: f.org_id.clone(),
                session_id: chat_sid.clone(),
                turn_id: chat_tid.clone(),
                turn_seq: 1,
                agent_id: agent_a,
                agent_name: "Agent A".to_string(),
                agent_role: "Lead".to_string(),
                model: None,
                profile: None,
                prompt: "run guarded tool".to_string(),
                workspace_context: String::new(),
                history: Vec::new(),
                effective_autonomy: ChatAutonomyMode::ApprovalRequired,
                working_directory: None,
                repository: None,
                base_ref: None,
                existing_handle: None,
                mcp_bridge: None,
                timeout: Duration::from_secs(30),
                approval_bridge: Some(bridge),
                approval_timeout: Some(Duration::from_secs(10)),
            };

            let cancel_for_turn = Arc::clone(&cancel_notify);
            let reason_for_turn = Arc::clone(&interrupt_reason);
            let provider_for_turn = Arc::clone(&provider_arc);
            let turn_handle = tokio::spawn(async move {
                let cancelled = cancel_for_turn.notified();
                tokio::pin!(cancelled);
                cancelled.as_mut().enable();
                tokio::select! {
                    biased;
                    _ = &mut cancelled => {
                        let reason = reason_for_turn
                            .lock()
                            .unwrap()
                            .clone()
                            .unwrap_or_else(|| "Interrupted".to_string());
                        let _ = provider_for_turn
                            .interrupt_turn(&chat_sid, &chat_tid, &reason)
                            .await;
                    }
                    _ = provider_for_turn.run_turn(turn_req, event_tx) => {}
                }
            });

            let turn_start_req_id =
                match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
                    .await
                    .expect("expected TurnStart")
                    .expect("outbound open")
                {
                    TunnelFrame::RpcRequest { request_id, .. } => request_id,
                    other => panic!("expected RpcRequest(TurnStart), got {other:?}"),
                };

            registry
                .handle_inbound_frame(
                    &host_id,
                    conn_id,
                    TunnelFrame::TurnApprovalRequest {
                        turn_id: ChatTurnId::new(f.remote_turn_id.as_str()).unwrap(),
                        approval_id: "happr_deadlock_cas".to_string(),
                        action: ActionType::RunTests,
                        summary: "Run tests".to_string(),
                        repository: None,
                    },
                )
                .await;

            let card_id =
                match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
                    .await
                    .expect("expected TurnApprovalRegistered")
                    .expect("outbound open")
                {
                    TunnelFrame::TurnApprovalRegistered {
                        approval_id,
                        decision_card_id,
                    } => {
                        assert_eq!(approval_id, "happr_deadlock_cas");
                        decision_card_id.expect("registered card_id")
                    }
                    other => panic!("expected TurnApprovalRegistered, got {other:?}"),
                };

            // Simulate lease loss AND an in-flight owner approval that wins CAS right as the
            // remote host sends `TurnApprovalCancel(timed_out)`.
            f.backend
                .complete_comms_turn(&CompleteCommsTurnInput {
                    org_id: f.org_id.clone(),
                    room_id: f.room_id.clone(),
                    turn_id: f.remote_turn_id.clone(),
                    status: CommsTurnStatus::Failed,
                    error_message: Some("lease expired during CAS race".to_string()),
                })
                .await
                .unwrap();

            let resolving_done = Arc::new(Notify::new());
            let tx = {
                let mut map = engine.pending_room_approvals.lock().unwrap();
                let entry = map
                    .get_mut(&(f.org_id.clone(), f.room_id.clone(), card_id.clone()))
                    .expect("room approval entry registered");
                entry.waiter_claimed_by_owner = true;
                match std::mem::replace(
                    &mut entry.state,
                    RoomApprovalState::Resolving {
                        done: Arc::clone(&resolving_done),
                    },
                ) {
                    RoomApprovalState::Pending { tx } => tx,
                    _ => panic!("expected Pending room approval"),
                }
            };

            registry
                .handle_inbound_frame(
                    &host_id,
                    conn_id,
                    TunnelFrame::TurnApprovalCancel {
                        approval_id: "happr_deadlock_cas".to_string(),
                        decision_card_id: Some(card_id.clone()),
                        resolution: "timed_out".to_string(),
                        reason: "approval timed out".to_string(),
                    },
                )
                .await;

            let engine_for_resolve = engine.clone();
            let org_for_resolve = f.org_id.clone();
            let room_for_resolve = f.room_id.clone();
            let card_for_resolve = card_id.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(40)).await;
                {
                    let mut map = engine_for_resolve.pending_room_approvals.lock().unwrap();
                    if let Some(entry) =
                        map.get_mut(&(org_for_resolve, room_for_resolve, card_for_resolve.clone()))
                    {
                        entry.state = RoomApprovalState::Resolved;
                    }
                }
                resolving_done.notify_waiters();
                let _ = tx.send(ChatApprovalDecision::Approved {
                    decision_card_id: card_for_resolve,
                    resolution: "approved by owner".to_string(),
                });
            });

            // Intentionally hold all `TurnInterrupt` RPC requests unanswered until AFTER both
            // `TurnApprovalResponse` (strictly first) and `TurnApprovalCancelAck` (strictly second)
            // are received.
            let mut saw_downgraded_response = false;
            let mut saw_cancel_ack = false;
            let mut interrupt_req_ids = Vec::new();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            while !saw_downgraded_response || !saw_cancel_ack || interrupt_req_ids.is_empty() {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                assert!(
                    !remaining.is_zero(),
                    "timed out waiting for downgraded TurnApprovalResponse + TurnApprovalCancelAck \
                     + TurnInterrupt (response={saw_downgraded_response}, ack={saw_cancel_ack}, \
                     interrupts={})",
                    interrupt_req_ids.len()
                );
                let frame = tokio::time::timeout(remaining, registered.outbound_rx.recv())
                    .await
                    .expect("must not deadlock awaiting TurnInterrupt")
                    .expect("outbound open");
                match frame {
                    TunnelFrame::TurnApprovalResponse {
                        approval_id,
                        approved,
                        decision_card_id,
                        resolution,
                        ..
                    } => {
                        assert!(
                            !saw_cancel_ack,
                            "TurnApprovalResponse must arrive strictly BEFORE TurnApprovalCancelAck"
                        );
                        assert_eq!(approval_id, "happr_deadlock_cas");
                        assert!(!approved, "lease loss must downgrade Approved to cancelled");
                        assert_eq!(decision_card_id, Some(card_id.clone()));
                        assert_eq!(resolution, "cancelled");
                        saw_downgraded_response = true;
                    }
                    TunnelFrame::TurnApprovalCancelAck {
                        approval_id,
                        outcome,
                    } => {
                        assert!(
                            saw_downgraded_response,
                            "TurnApprovalCancelAck must arrive strictly AFTER TurnApprovalResponse"
                        );
                        assert_eq!(approval_id, "happr_deadlock_cas");
                        assert_eq!(outcome, RemoteCancelApprovalOutcome::AlreadyResolved);
                        saw_cancel_ack = true;
                    }
                    TunnelFrame::RpcRequest {
                        request_id,
                        payload: HostRpcRequest::TurnInterrupt { .. },
                    } => {
                        interrupt_req_ids.push(request_id);
                    }
                    other => panic!("unexpected frame during CAS lease-loss test: {other:?}"),
                }
            }
            assert!(
                interrupt_flag.load(Ordering::SeqCst),
                "interrupt_flag must be set synchronously on lease loss"
            );

            for req_id in interrupt_req_ids {
                registry
                    .handle_inbound_frame(
                        &host_id,
                        conn_id,
                        TunnelFrame::RpcResponse {
                            request_id: req_id,
                            result: HostRpcResult::Ok {
                                payload: HostRpcResponse::Ack,
                            },
                        },
                    )
                    .await;
            }
            registry
                .handle_inbound_frame(
                    &host_id,
                    conn_id,
                    TunnelFrame::RpcResponse {
                        request_id: turn_start_req_id,
                        result: HostRpcResult::Ok {
                            payload: HostRpcResponse::TurnCompleted {
                                output: RemoteTurnOutput {
                                    new_handle: None,
                                    final_text: None,
                                    model: None,
                                    interrupted: true,
                                },
                            },
                        },
                    },
                )
                .await;
            tokio::pin!(turn_handle);
            let teardown_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                let remaining =
                    teardown_deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                tokio::select! {
                    _ = &mut turn_handle => break,
                    maybe_frame = tokio::time::timeout(remaining, registered.outbound_rx.recv()) => {
                        if let Ok(Some(TunnelFrame::RpcRequest { request_id, payload: HostRpcRequest::TurnInterrupt { .. } })) = maybe_frame {
                            registry
                                .handle_inbound_frame(
                                    &host_id,
                                    conn_id,
                                    TunnelFrame::RpcResponse {
                                        request_id,
                                        result: HostRpcResult::Ok {
                                            payload: HostRpcResponse::Ack,
                                        },
                                    },
                                )
                                .await;
                        }
                    }
                }
            }
        }
    }
}
