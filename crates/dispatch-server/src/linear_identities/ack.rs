//! Immediate `<2s` Dispatch-side `AgentSession` acknowledgement service.
//!
//! Consumes live inbound `AgentSession` subscription events (`created`, `prompted`, or `updated`
//! with a newly changed prompt), queries the agent's current availability (`Available`, `Busy`,
//! `Paused`, `Offline`), and dispatches a truthful `agentActivityCreate` mutation using the target
//! agent's own `actor=app` OAuth token within a strict `<1500ms` default deadline (inside the `<2s`
//! SLA budget).
//!
//! Duplicate deliveries (e.g., WebSocket reconnect replays or unchanged persisted prompts on status
//! transitions) are suppressed idempotently in bounded [`DedupeCache`] instances, while concurrent
//! in-flight deliveries coalesce on the leader's outcome so a transient failure never silently drops
//! a retry.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, OrgId};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::time::{Instant as TokioInstant, timeout_at};

use crate::linear_subscriptions::{
    AgentActivityAckResult, AgentSessionLatencyMeasurement, DedupeCache, EventSource,
    NormalizedLinearEvent, ResourceKind, is_create_action, is_prompted_action,
};

use super::LinearIdentityError;
use super::config::LinearIdentitiesConfig;
use super::graphql::{AgentActivityKind, CreateAgentActivityInput, LinearAgentGraphqlClient};
use super::oauth::{LinearAgentTokenStore, LinearOAuthClient};
use super::registry::LinearIdentityRegistry;
use super::routing::{is_delete_or_remove_action, is_terminal_agent_session_status, sha256_bytes};

/// Real-time execution availability state of an addressable organizational agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum AgentAvailability {
    /// Agent is idle and ready to begin the session immediately.
    Available,
    /// Agent is actively executing another ticket; the new request is queued.
    Busy {
        active_ticket_id: String,
        queue_depth: usize,
    },
    /// Agent is administratively paused.
    Paused {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// Agent worker host or runtime is currently offline.
    Offline,
}

/// Resolves the live availability state of an addressable agent for truthful `<2s` session acks.
#[async_trait]
pub trait AgentAvailabilityProvider: Send + Sync {
    async fn availability(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<AgentAvailability, LinearIdentityError>;
}

/// Deterministic in-memory [`AgentAvailabilityProvider`] (defaults to [`AgentAvailability::Available`]).
#[derive(Debug, Default)]
pub struct InMemoryAgentAvailabilityProvider {
    states: RwLock<HashMap<(OrgId, AgentId), AgentAvailability>>,
}

impl InMemoryAgentAvailabilityProvider {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_availability(
        &self,
        org_id: OrgId,
        agent_id: AgentId,
        availability: AgentAvailability,
    ) {
        let mut guard = self.states.write().expect("lock poisoned");
        guard.insert((org_id, agent_id), availability);
    }
}

#[async_trait]
impl AgentAvailabilityProvider for InMemoryAgentAvailabilityProvider {
    async fn availability(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<AgentAvailability, LinearIdentityError> {
        let guard = self.states.read().expect("lock poisoned");
        Ok(guard
            .get(&(org_id.clone(), agent_id.clone()))
            .cloned()
            .unwrap_or(AgentAvailability::Available))
    }
}

/// Structured receipt emitted when Dispatch acknowledges an inbound `AgentSession` event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentSessionAckReceipt {
    pub session_id: String,
    pub agent_id: AgentId,
    pub availability: AgentAvailability,
    pub activity_id: String,
    pub activity_kind: AgentActivityKind,
    pub ack_body: String,
    pub rpc_latency_ms: u64,
    pub ack_latency_ms: i64,
    pub within_sla_2000ms: bool,
    pub authoritative_event_timestamp: DateTime<Utc>,
    pub has_authoritative_timestamp: bool,
    pub latency_measurement: AgentSessionLatencyMeasurement,
}

/// Outcome returned by [`AgentSessionAckService::handle_event`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum AgentSessionAckOutcome {
    Acked(Box<AgentSessionAckReceipt>),
    DuplicateSuppressed {
        session_id: String,
        event_dedupe_key: String,
    },
    Ignored {
        reason: String,
    },
}

#[derive(Clone, Copy)]
struct CommittedPrompt {
    prompt_hash: [u8; 32],
    leader_id: u64,
    authoritative_updated_at: Option<DateTime<Utc>>,
    committed_at: Instant,
}

#[derive(Clone, Copy)]
struct SessionPromptState {
    highest_admitted_leader_id: u64,
    highest_authoritative_updated_at: Option<DateTime<Utc>>,
    latest_committed: Option<CommittedPrompt>,
    seen_at: Instant,
    seq: u64,
}

fn is_strictly_older_timestamp(
    candidate: Option<DateTime<Utc>>,
    reference: Option<DateTime<Utc>>,
) -> bool {
    matches!((candidate, reference), (Some(c), Some(r)) if c < r)
}

fn max_optional_timestamp(
    a: Option<DateTime<Utc>>,
    b: Option<DateTime<Utc>>,
) -> Option<DateTime<Utc>> {
    match (a, b) {
        (Some(lhs), Some(rhs)) => Some(lhs.max(rhs)),
        (lhs, rhs) => lhs.or(rhs),
    }
}

/// Bounded per-session cache storing:
/// - `highest_admitted_leader_id` (monotonic watermark across admitted prompt leaders, including
///   in-flight or failed turns, so newer turns never collapse onto a superseded in-flight leader
///   or stale committed prompt),
/// - `highest_authoritative_updated_at` (monotonic authoritative server `updatedAt` watermark per
///   session, so delayed out-of-order `agentSessionUpdated` status echoes from older turns cannot
///   double-ack or clobber newer committed state),
/// - `latest_committed` (most recently acknowledged non-superseded prompt hash, suppressing
///   `agentSessionUpdated` echoes while allowing legitimate `A -> B -> A` sequences within TTL).
struct LatestSessionPromptCache {
    max_entries: usize,
    ttl: Duration,
    entries: HashMap<String, SessionPromptState>,
    order: VecDeque<(String, u64)>,
    next_seq: u64,
}

impl LatestSessionPromptCache {
    fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            max_entries,
            ttl,
            entries: HashMap::with_capacity(max_entries.min(4_096)),
            order: VecDeque::with_capacity(max_entries.min(4_096)),
            next_seq: 0,
        }
    }

    fn is_stale_update_timestamp(
        &mut self,
        session_key: &str,
        authoritative_updated_at: Option<DateTime<Utc>>,
        now: Instant,
    ) -> bool {
        self.evict_expired(now);
        let Some(candidate_ts) = authoritative_updated_at else {
            return false;
        };
        self.entries
            .get(session_key)
            .filter(|entry| now.saturating_duration_since(entry.seen_at) < self.ttl)
            .and_then(|entry| entry.highest_authoritative_updated_at)
            .is_some_and(|highest_ts| candidate_ts < highest_ts)
    }

    fn matches_update_echo(
        &mut self,
        session_key: &str,
        prompt_hash: [u8; 32],
        now: Instant,
    ) -> bool {
        self.evict_expired(now);
        self.entries
            .get(session_key)
            .filter(|entry| now.saturating_duration_since(entry.seen_at) < self.ttl)
            .is_some_and(|entry| {
                entry.latest_committed.is_some_and(|committed| {
                    committed.prompt_hash == prompt_hash
                        && committed.leader_id >= entry.highest_admitted_leader_id
                        && !is_strictly_older_timestamp(
                            committed.authoritative_updated_at,
                            entry.highest_authoritative_updated_at,
                        )
                        && now.saturating_duration_since(committed.committed_at) < self.ttl
                })
            })
    }

    fn active_session_watermarks(
        &mut self,
        session_key: &str,
        now: Instant,
    ) -> Option<(u64, Option<DateTime<Utc>>)> {
        self.evict_expired(now);
        self.entries
            .get(session_key)
            .filter(|entry| now.saturating_duration_since(entry.seen_at) < self.ttl)
            .map(|entry| {
                (
                    entry.highest_admitted_leader_id,
                    entry.highest_authoritative_updated_at,
                )
            })
    }

    /// Advances the per-session admitted-leader and authoritative-timestamp watermarks without
    /// rolling back on failure/drop, and clears any superseded `latest_committed` entry so a newly
    /// admitted or failed turn is never falsely suppressed against an older committed prompt.
    fn record_admitted(
        &mut self,
        session_key: String,
        leader_id: u64,
        authoritative_updated_at: Option<DateTime<Utc>>,
        now: Instant,
    ) {
        self.evict_expired(now);
        if self.max_entries == 0 {
            return;
        }
        let existing_live = self
            .entries
            .get(&session_key)
            .copied()
            .filter(|entry| now.saturating_duration_since(entry.seen_at) < self.ttl);
        let prev_highest_ts =
            existing_live.and_then(|entry| entry.highest_authoritative_updated_at);
        if is_strictly_older_timestamp(authoritative_updated_at, prev_highest_ts) {
            // An out-of-order older turn arrived after a newer authoritative turn: do not clear
            // or overwrite the newer session watermarks or `latest_committed`.
            return;
        }
        let highest_admitted_leader_id = existing_live.map_or(leader_id, |entry| {
            entry.highest_admitted_leader_id.max(leader_id)
        });
        let highest_authoritative_updated_at =
            max_optional_timestamp(prev_highest_ts, authoritative_updated_at);
        let latest_committed = existing_live
            .and_then(|entry| entry.latest_committed)
            .filter(|committed| {
                now.saturating_duration_since(committed.committed_at) < self.ttl
                    && committed.leader_id >= highest_admitted_leader_id
                    && !is_strictly_older_timestamp(
                        committed.authoritative_updated_at,
                        highest_authoritative_updated_at,
                    )
            });
        self.upsert_entry(
            session_key,
            highest_admitted_leader_id,
            highest_authoritative_updated_at,
            latest_committed,
            now,
        );
    }

    /// Updates `latest_committed` for `session_key` only if this leader has not been superseded by
    /// a newer admitted `leader_id` or newer authoritative `updated_at`, preventing out-of-order
    /// completions from installing stale prompts that could suppress later turns.
    fn record_committed(
        &mut self,
        session_key: String,
        prompt_hash: [u8; 32],
        leader_id: u64,
        authoritative_updated_at: Option<DateTime<Utc>>,
        now: Instant,
    ) {
        self.evict_expired(now);
        if self.max_entries == 0 {
            return;
        }
        let existing_live = self
            .entries
            .get(&session_key)
            .copied()
            .filter(|entry| now.saturating_duration_since(entry.seen_at) < self.ttl);
        let prev_highest_ts =
            existing_live.and_then(|entry| entry.highest_authoritative_updated_at);
        if is_strictly_older_timestamp(authoritative_updated_at, prev_highest_ts) {
            return;
        }
        let highest_admitted_leader_id = existing_live.map_or(leader_id, |entry| {
            entry.highest_admitted_leader_id.max(leader_id)
        });
        let highest_authoritative_updated_at =
            max_optional_timestamp(prev_highest_ts, authoritative_updated_at);
        let existing_committed = existing_live
            .and_then(|entry| entry.latest_committed)
            .filter(|committed| {
                now.saturating_duration_since(committed.committed_at) < self.ttl
                    && committed.leader_id >= highest_admitted_leader_id
                    && !is_strictly_older_timestamp(
                        committed.authoritative_updated_at,
                        highest_authoritative_updated_at,
                    )
            });
        let latest_committed = if leader_id >= highest_admitted_leader_id {
            match existing_committed {
                Some(prev)
                    if prev.leader_id > leader_id
                        || is_strictly_older_timestamp(
                            authoritative_updated_at,
                            prev.authoritative_updated_at,
                        ) =>
                {
                    Some(prev)
                }
                _ => Some(CommittedPrompt {
                    prompt_hash,
                    leader_id,
                    authoritative_updated_at,
                    committed_at: now,
                }),
            }
        } else {
            existing_committed
        };
        self.upsert_entry(
            session_key,
            highest_admitted_leader_id,
            highest_authoritative_updated_at,
            latest_committed,
            now,
        );
    }

    fn upsert_entry(
        &mut self,
        session_key: String,
        highest_admitted_leader_id: u64,
        highest_authoritative_updated_at: Option<DateTime<Utc>>,
        latest_committed: Option<CommittedPrompt>,
        now: Instant,
    ) {
        if !self.entries.contains_key(&session_key) {
            while self.entries.len() >= self.max_entries {
                let Some((oldest_key, oldest_seq)) = self.order.pop_front() else {
                    break;
                };
                if self
                    .entries
                    .get(&oldest_key)
                    .is_some_and(|entry| entry.seq == oldest_seq)
                {
                    self.entries.remove(&oldest_key);
                }
            }
        }
        self.next_seq = self.next_seq.saturating_add(1);
        let seq = self.next_seq;
        self.entries.insert(
            session_key.clone(),
            SessionPromptState {
                highest_admitted_leader_id,
                highest_authoritative_updated_at,
                latest_committed,
                seen_at: now,
                seq,
            },
        );
        self.order.push_back((session_key, seq));
        if self.order.len() > self.max_entries.saturating_mul(4).max(16) {
            self.order
                .retain(|(k, s)| self.entries.get(k).is_some_and(|entry| entry.seq == *s));
        }
    }

    fn evict_expired(&mut self, now: Instant) {
        while let Some((front_key, front_seq)) = self.order.front() {
            match self.entries.get(front_key) {
                Some(entry) if entry.seq == *front_seq => {
                    if now.saturating_duration_since(entry.seen_at) < self.ttl {
                        break;
                    }
                    let (expired_key, _) = self.order.pop_front().expect("checked front");
                    self.entries.remove(&expired_key);
                }
                _ => {
                    self.order.pop_front();
                }
            }
        }
    }
}

/// Bounded TTL cache for tracking unacknowledged authoritative dual-stream twins that failed
/// transiently, so sequential retries or trailing twins arriving right after a leader drops are
/// not falsely suppressed as stale when a newer turn has already advanced the session watermark.
struct FailedTwinCache {
    max_entries: usize,
    ttl: Duration,
    entries: HashMap<String, (Instant, u64)>,
    order: VecDeque<(String, u64)>,
    next_seq: u64,
}

impl FailedTwinCache {
    fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            max_entries,
            ttl,
            entries: HashMap::with_capacity(max_entries.min(4_096)),
            order: VecDeque::with_capacity(max_entries.min(4_096)),
            next_seq: 0,
        }
    }

    fn record(&mut self, key: String, now: Instant) {
        self.evict_expired(now);
        if self.max_entries == 0 {
            return;
        }
        if !self.entries.contains_key(&key) {
            while self.entries.len() >= self.max_entries {
                let Some((oldest_key, oldest_seq)) = self.order.pop_front() else {
                    break;
                };
                if self
                    .entries
                    .get(&oldest_key)
                    .is_some_and(|&(_, cur_seq)| cur_seq == oldest_seq)
                {
                    self.entries.remove(&oldest_key);
                }
            }
        }
        self.next_seq = self.next_seq.saturating_add(1);
        let seq = self.next_seq;
        self.entries.insert(key.clone(), (now, seq));
        self.order.push_back((key, seq));
        if self.order.len() > self.max_entries.saturating_mul(4).max(16) {
            self.order
                .retain(|(k, s)| self.entries.get(k).is_some_and(|&(_, cur)| cur == *s));
        }
    }

    fn contains_at(&mut self, key: &str, now: Instant) -> bool {
        self.evict_expired(now);
        self.entries
            .get(key)
            .is_some_and(|&(seen_at, _)| now.saturating_duration_since(seen_at) < self.ttl)
    }

    fn remove(&mut self, key: &str) {
        self.entries.remove(key);
    }

    fn evict_expired(&mut self, now: Instant) {
        while let Some((front_key, front_seq)) = self.order.front() {
            match self.entries.get(front_key) {
                Some(&(seen_at, cur_seq)) if cur_seq == *front_seq => {
                    if now.saturating_duration_since(seen_at) < self.ttl {
                        break;
                    }
                    let (expired_key, _) = self.order.pop_front().expect("checked front");
                    self.entries.remove(&expired_key);
                }
                _ => {
                    self.order.pop_front();
                }
            }
        }
    }
}

struct InFlightPromptLeader {
    leader_id: u64,
    updated_at: DateTime<Utc>,
    has_authoritative_updated_at: bool,
    from_update_fallback: bool,
    rx: watch::Receiver<Option<bool>>,
}

type InFlightPromptMap = HashMap<(String, [u8; 32]), Vec<InFlightPromptLeader>>;

struct AckDedupeState {
    completed: DedupeCache,
    completed_update_twins: DedupeCache,
    completed_prompt_twins: DedupeCache,
    failed_authoritative_twins: FailedTwinCache,
    latest_prompts: LatestSessionPromptCache,
    in_flight: HashMap<String, watch::Receiver<Option<bool>>>,
    in_flight_prompts: InFlightPromptMap,
    in_flight_waiters: HashMap<String, usize>,
    next_leader_id: u64,
}

struct WaiterGuard {
    state: Arc<Mutex<AckDedupeState>>,
    session_key: String,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.state.lock()
            && let Some(count) = guard.in_flight_waiters.get_mut(&self.session_key)
        {
            *count = count.saturating_sub(1);
            if *count == 0 {
                guard.in_flight_waiters.remove(&self.session_key);
            }
        }
    }
}

fn dual_stream_twin_key(
    session_key: &str,
    prompt_hash: [u8; 32],
    updated_at: DateTime<Utc>,
) -> String {
    let mut hex = String::with_capacity(64);
    for byte in prompt_hash {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    format!(
        "{session_key}:{hex}:{}",
        updated_at.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
    )
}

struct InFlightGuard {
    state: Arc<Mutex<AckDedupeState>>,
    event_key: String,
    session_key: String,
    prompt_hash: Option<[u8; 32]>,
    event_updated_at: DateTime<Utc>,
    has_authoritative_updated_at: bool,
    from_update_fallback: bool,
    leader_id: u64,
    tx: Option<watch::Sender<Option<bool>>>,
    committed: bool,
}

impl InFlightGuard {
    fn commit(mut self) {
        {
            let mut guard = self.state.lock().expect("lock poisoned");
            guard.in_flight.remove(&self.event_key);
            if let Some(hash) = self.prompt_hash {
                let pkey = (self.session_key.clone(), hash);
                if let Some(leaders) = guard.in_flight_prompts.get_mut(&pkey) {
                    leaders.retain(|leader| leader.leader_id != self.leader_id);
                    if leaders.is_empty() {
                        guard.in_flight_prompts.remove(&pkey);
                    }
                }
                let authoritative_updated_at = self
                    .has_authoritative_updated_at
                    .then_some(self.event_updated_at);
                guard.latest_prompts.record_committed(
                    self.session_key.clone(),
                    hash,
                    self.leader_id,
                    authoritative_updated_at,
                    Instant::now(),
                );
                if self.has_authoritative_updated_at {
                    let twin_key =
                        dual_stream_twin_key(&self.session_key, hash, self.event_updated_at);
                    guard.failed_authoritative_twins.remove(&twin_key);
                    if self.from_update_fallback {
                        guard.completed_update_twins.record(twin_key);
                    } else {
                        guard.completed_prompt_twins.record(twin_key);
                    }
                }
            }
            guard.completed.record(self.event_key.clone());
        }
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(true));
        }
        self.committed = true;
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if !self.committed {
            if let Ok(mut guard) = self.state.lock() {
                guard.in_flight.remove(&self.event_key);
                if let Some(hash) = self.prompt_hash {
                    let pkey = (self.session_key.clone(), hash);
                    if let Some(leaders) = guard.in_flight_prompts.get_mut(&pkey) {
                        leaders.retain(|leader| leader.leader_id != self.leader_id);
                        if leaders.is_empty() {
                            guard.in_flight_prompts.remove(&pkey);
                        }
                    }
                    if self.has_authoritative_updated_at {
                        let twin_key =
                            dual_stream_twin_key(&self.session_key, hash, self.event_updated_at);
                        guard
                            .failed_authoritative_twins
                            .record(twin_key, Instant::now());
                    }
                }
            }
            if let Some(tx) = self.tx.take() {
                let _ = tx.send(Some(false));
            }
        }
    }
}

enum LeadershipAcquisition {
    Acquired(InFlightGuard),
    AlreadyCompleted,
    WaitForLeader {
        rx: watch::Receiver<Option<bool>>,
        allow_stale_takeover: bool,
        _waiter_guard: WaiterGuard,
    },
}

/// Immediate `<2s` Dispatch-side `AgentSession` acknowledgement coordinator.
#[derive(Clone)]
pub struct AgentSessionAckService {
    config: LinearIdentitiesConfig,
    registry: LinearIdentityRegistry,
    token_store: Arc<dyn LinearAgentTokenStore>,
    oauth_client: Arc<LinearOAuthClient>,
    graphql_client: Arc<dyn LinearAgentGraphqlClient>,
    availability: Arc<dyn AgentAvailabilityProvider>,
    dedupe: Arc<Mutex<AckDedupeState>>,
}

impl AgentSessionAckService {
    pub fn new(
        config: LinearIdentitiesConfig,
        registry: LinearIdentityRegistry,
        token_store: Arc<dyn LinearAgentTokenStore>,
        oauth_client: Arc<LinearOAuthClient>,
        graphql_client: Arc<dyn LinearAgentGraphqlClient>,
        availability: Arc<dyn AgentAvailabilityProvider>,
    ) -> Result<Self, LinearIdentityError> {
        config.validate()?;
        let dedupe = Arc::new(Mutex::new(AckDedupeState {
            completed: DedupeCache::new(config.ack_dedupe_capacity, config.ack_dedupe_ttl),
            completed_update_twins: DedupeCache::new(
                config.ack_dedupe_capacity,
                config.ack_dedupe_ttl,
            ),
            completed_prompt_twins: DedupeCache::new(
                config.ack_dedupe_capacity,
                config.ack_dedupe_ttl,
            ),
            failed_authoritative_twins: FailedTwinCache::new(
                config.ack_dedupe_capacity,
                config.ack_dedupe_ttl,
            ),
            latest_prompts: LatestSessionPromptCache::new(
                config.ack_dedupe_capacity,
                config.ack_dedupe_ttl,
            ),
            in_flight: HashMap::new(),
            in_flight_prompts: HashMap::new(),
            in_flight_waiters: HashMap::new(),
            next_leader_id: 0,
        }));
        Ok(Self {
            config,
            registry,
            token_store,
            oauth_client,
            graphql_client,
            availability,
            dedupe,
        })
    }

    /// Returns the number of concurrent callers currently waiting on an in-flight acknowledgement
    /// leader for `(org_id, session_id)`.
    pub fn in_flight_waiter_count(&self, org_id: &OrgId, session_id: &str) -> usize {
        let session_key = format!("{org_id}:{session_id}");
        self.dedupe
            .lock()
            .expect("lock poisoned")
            .in_flight_waiters
            .get(&session_key)
            .copied()
            .unwrap_or(0)
    }

    /// Processes an inbound [`NormalizedLinearEvent`] and, if it is a live `AgentSession`
    /// subscription event (`created`, `prompted`, or `updated` with a newly changed prompt) for a
    /// registered enabled agent, immediately sends an `agentActivityCreate` acknowledgement within
    /// the configured `<2s` SLA budget.
    pub async fn handle_event(
        &self,
        org_id: &OrgId,
        event: &NormalizedLinearEvent,
    ) -> Result<AgentSessionAckOutcome, LinearIdentityError> {
        let ack_timeout = self.config.ack_http_timeout;
        let deadline = TokioInstant::now() + ack_timeout;

        if event.resource != ResourceKind::AgentSession {
            return Ok(AgentSessionAckOutcome::Ignored {
                reason: format!(
                    "resource `{}` is not an AgentSession",
                    event.resource.as_str()
                ),
            });
        }
        if event.source != EventSource::Subscription {
            return Ok(AgentSessionAckOutcome::Ignored {
                reason: "historical catch-up AgentSession events are not acknowledged".to_string(),
            });
        }
        if !should_ack_agent_session_event(event) {
            return Ok(AgentSessionAckOutcome::Ignored {
                reason: format!(
                    "AgentSession action `{}` does not require an immediate ack",
                    event.action
                ),
            });
        }

        let Some(snapshot) = event.agent_session.as_ref() else {
            return Ok(AgentSessionAckOutcome::Ignored {
                reason: "AgentSession event missing typed snapshot metadata".to_string(),
            });
        };

        let session_id = event.entity_id.trim().to_string();
        if session_id.is_empty() {
            return Err(LinearIdentityError::InvalidField {
                field: "session_id",
                reason: "AgentSession entity_id must not be empty".to_string(),
            });
        }

        // Bound identity lookup, in-flight coalescing, availability lookup, token resolution,
        // and GraphQL ack RPC under a single end-to-end `deadline`.
        let work = self.execute_ack_within_deadline(org_id, event, snapshot, &session_id);
        match timeout_at(deadline, work).await {
            Ok(result) => result,
            Err(_) => Err(LinearIdentityError::AckTimeout {
                session_id,
                timeout: ack_timeout,
            }),
        }
    }

    async fn execute_ack_within_deadline(
        &self,
        org_id: &OrgId,
        event: &NormalizedLinearEvent,
        snapshot: &crate::linear_subscriptions::LinearAgentSessionEventSnapshot,
        session_id: &str,
    ) -> Result<AgentSessionAckOutcome, LinearIdentityError> {
        // Resolve target agent from explicit `appUserId` / `actorId`; only fall back to
        // `delegateId` when neither explicit session target field is present.
        let candidate_actors: Vec<&str> =
            if snapshot.app_user_id.is_some() || snapshot.actor_id.is_some() {
                [
                    snapshot.app_user_id.as_deref(),
                    snapshot.actor_id.as_deref(),
                ]
                .into_iter()
                .flatten()
                .collect()
            } else {
                snapshot.delegate_id.as_deref().into_iter().collect()
            };

        let mut resolved_identity = None;
        for candidate_actor in candidate_actors {
            if let Some(identity) = self.registry.get_by_actor(org_id, candidate_actor).await?
                && identity.enabled
            {
                resolved_identity = Some(identity);
                break;
            }
        }

        let Some(identity) = resolved_identity else {
            return Ok(AgentSessionAckOutcome::Ignored {
                reason: "no enabled addressable agent identity matched AgentSession target"
                    .to_string(),
            });
        };

        let is_update_fallback =
            !is_create_action(&event.action) && !is_prompted_action(&event.action);
        // Require an authoritative server `updatedAt` timestamp before keying or matching
        // dual-stream twins by `updated_at`, so payloads that omit `updatedAt` and fall back to
        // immutable `createdAt` never falsely suppress later `A -> B -> A` turns. Creation events
        // may still participate when `has_server_timestamp` is true because `createdAt == updatedAt`
        // at creation time (and the paired `update` side still requires `has_updated_at`).
        let has_authoritative_updated_at =
            event.has_server_timestamp && (event.has_updated_at || is_create_action(&event.action));
        let session_key = format!("{org_id}:{session_id}");
        let prompt_hash = snapshot
            .prompt_body
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(sha256_bytes);
        let composite_dedupe_key = format!("{org_id}:{session_id}:{}", event.dedupe_key);

        let mut exact_twin_takeover = false;
        let in_flight_guard = loop {
            match self.try_acquire_leadership(
                &composite_dedupe_key,
                &session_key,
                prompt_hash,
                event.updated_at,
                has_authoritative_updated_at,
                is_update_fallback,
                exact_twin_takeover,
            ) {
                LeadershipAcquisition::Acquired(guard) => break guard,
                LeadershipAcquisition::AlreadyCompleted => {
                    return Ok(AgentSessionAckOutcome::DuplicateSuppressed {
                        session_id: session_id.to_string(),
                        event_dedupe_key: event.dedupe_key.clone(),
                    });
                }
                LeadershipAcquisition::WaitForLeader {
                    mut rx,
                    allow_stale_takeover,
                    _waiter_guard,
                } => {
                    // Wait for the concurrent leader to finish. If the leader succeeds, record
                    // this follower's own `composite_dedupe_key` in `completed` (so later replays
                    // of a coalesced `prompted` key stay suppressed) and return DuplicateSuppressed;
                    // if an exact-event or exact-twin leader fails or drops, preserve
                    // `exact_twin_takeover` so the waking caller takes over cleanly instead of
                    // being suppressed as stale.
                    loop {
                        if let Some(succeeded) = *rx.borrow() {
                            if succeeded {
                                self.dedupe
                                    .lock()
                                    .expect("lock poisoned")
                                    .completed
                                    .record(composite_dedupe_key.clone());
                                return Ok(AgentSessionAckOutcome::DuplicateSuppressed {
                                    session_id: session_id.to_string(),
                                    event_dedupe_key: event.dedupe_key.clone(),
                                });
                            }
                            if allow_stale_takeover {
                                exact_twin_takeover = true;
                            }
                            break;
                        }
                        if rx.changed().await.is_err() {
                            if allow_stale_takeover {
                                exact_twin_takeover = true;
                            }
                            break;
                        }
                    }
                }
            }
        };

        let agent_id = identity.agent_id.clone();
        let availability = self.availability.availability(org_id, &agent_id).await?;
        let (activity_kind, ephemeral, ack_body) = format_availability_ack(&availability);

        // Use non-blocking proactive refresh on the `<2s` ack fast path so a slow OAuth refresh
        // during the proactive leeway window never stalls an unexpired token into `AckTimeout`,
        // while still running detached singleflight refresh when expired.
        let token = self
            .oauth_client
            .get_valid_access_token_for_fast_path(
                Arc::clone(&self.token_store),
                org_id.clone(),
                agent_id.clone(),
                Utc::now(),
            )
            .await?;

        let activity_input = CreateAgentActivityInput {
            agent_session_id: session_id.to_string(),
            kind: activity_kind,
            body: ack_body.clone(),
            ephemeral,
        };

        // Rely on the outer `timeout_at(deadline, ...)` rather than racing an identical inner
        // reqwest timeout, and perform a bounded single 401 refresh-and-retry if a cached token
        // was revoked or invalidated early by Linear.
        let created = match self
            .graphql_client
            .create_agent_activity_raw(&token.access_token, &activity_input, None)
            .await
        {
            Err(LinearIdentityError::AuthRejected { status: 401, .. }) => {
                let refreshed = self
                    .oauth_client
                    .force_refresh_access_token_detached(
                        Arc::clone(&self.token_store),
                        org_id.clone(),
                        agent_id.clone(),
                        token.access_token,
                    )
                    .await?;
                self.graphql_client
                    .create_agent_activity_raw(&refreshed.access_token, &activity_input, None)
                    .await?
            }
            other => other?,
        };

        // Mark completed in the bounded dedupe caches only after Linear accepts the ack.
        in_flight_guard.commit();

        let mut measurement = AgentSessionLatencyMeasurement::from_event(event);
        measurement.record_ack_success(&AgentActivityAckResult {
            success: created.success,
            rpc_latency_ms: created.rpc_latency_ms,
            completed_at: created.completed_at,
            created_at: created.created_at,
        });

        let ack_latency_ms = measurement
            .end_to_end_ack_ms
            .unwrap_or_else(|| i64::try_from(created.rpc_latency_ms).unwrap_or(i64::MAX));
        let sla_ms = i64::try_from(self.config.ack_sla.as_millis()).unwrap_or(2_000);
        let within_sla_2000ms =
            measurement.ack_within_2s_target.unwrap_or(false) && ack_latency_ms <= sla_ms;

        Ok(AgentSessionAckOutcome::Acked(Box::new(
            AgentSessionAckReceipt {
                session_id: session_id.to_string(),
                agent_id,
                availability,
                activity_id: created.activity_id,
                activity_kind,
                ack_body,
                rpc_latency_ms: created.rpc_latency_ms,
                ack_latency_ms,
                within_sla_2000ms,
                authoritative_event_timestamp: measurement.event_timestamp,
                has_authoritative_timestamp: measurement.has_authoritative_timestamp,
                latency_measurement: measurement,
            },
        )))
    }

    #[allow(clippy::too_many_arguments)]
    fn try_acquire_leadership(
        &self,
        event_key: &str,
        session_key: &str,
        prompt_hash: Option<[u8; 32]>,
        event_updated_at: DateTime<Utc>,
        has_authoritative_updated_at: bool,
        is_update_fallback: bool,
        exact_twin_takeover: bool,
    ) -> LeadershipAcquisition {
        let mut guard = self.dedupe.lock().expect("lock poisoned");
        let now = Instant::now();
        if guard.completed.contains_at(event_key, now) {
            return LeadershipAcquisition::AlreadyCompleted;
        }
        let authoritative_updated_at = has_authoritative_updated_at.then_some(event_updated_at);
        // 1. Symmetric already-committed exact dual-stream twin suppression (always checked before
        //    in-flight lookup so an already-succeeded twin immediately suppresses).
        if let Some(hash) = prompt_hash
            && has_authoritative_updated_at
        {
            let twin_key = dual_stream_twin_key(session_key, hash, event_updated_at);
            let matched_committed_twin = if is_update_fallback {
                guard.completed_prompt_twins.contains_at(&twin_key, now)
                    || guard.completed_update_twins.contains_at(&twin_key, now)
            } else {
                guard.completed_update_twins.contains_at(&twin_key, now)
            };
            if matched_committed_twin {
                guard.completed.record(event_key.to_string());
                return LeadershipAcquisition::AlreadyCompleted;
            }
        }
        // 2. Exact same-event in-flight coalescing. Every entry in `guard.in_flight` is an
        //    already-admitted leader for this exact `event_key` (including `created` + `update`
        //    twins sharing a canonical `dedupe_key` and same-event `update` replays), so preserve
        //    `allow_stale_takeover: true` on leader failure.
        if let Some(rx) = guard.in_flight.get(event_key).cloned() {
            *guard
                .in_flight_waiters
                .entry(session_key.to_string())
                .or_insert(0) += 1;
            return LeadershipAcquisition::WaitForLeader {
                rx,
                allow_stale_takeover: true,
                _waiter_guard: WaiterGuard {
                    state: Arc::clone(&self.dedupe),
                    session_key: session_key.to_string(),
                },
            };
        }
        // 3. In-flight exact dual-stream twin coalescing MUST run before stale-timestamp
        //    suppression so a delayed `U1(A, t1)` arriving while `P1(A, t1)` (or another `U1`
        //    key for `(A, t1)`) is still in flight waits on that leader and cleanly takes over if
        //    it fails transiently.
        if let Some(hash) = prompt_hash
            && has_authoritative_updated_at
            && let Some(rx) = guard
                .in_flight_prompts
                .get(&(session_key.to_string(), hash))
                .and_then(|leaders| {
                    leaders.iter().rev().find(|leader| {
                        (is_update_fallback || leader.from_update_fallback)
                            && leader.has_authoritative_updated_at
                            && leader.updated_at == event_updated_at
                    })
                })
                .map(|leader| leader.rx.clone())
        {
            *guard
                .in_flight_waiters
                .entry(session_key.to_string())
                .or_insert(0) += 1;
            return LeadershipAcquisition::WaitForLeader {
                rx,
                allow_stale_takeover: true,
                _waiter_guard: WaiterGuard {
                    state: Arc::clone(&self.dedupe),
                    session_key: session_key.to_string(),
                },
            };
        }
        // 4. For `update`/`updated` fallback events (when NOT waking from a failed exact-event /
        //    exact-twin takeover AND NOT retrying a recently failed authoritative twin): suppress
        //    delayed status echoes whose authoritative `updated_at` is strictly older than the
        //    session's highest observed authoritative `updated_at`, or unchanged prompts matching
        //    the session's non-superseded `latest_committed` entry.
        if let Some(hash) = prompt_hash
            && is_update_fallback
        {
            let is_failed_twin_retry = has_authoritative_updated_at && {
                let twin_key = dual_stream_twin_key(session_key, hash, event_updated_at);
                guard.failed_authoritative_twins.contains_at(&twin_key, now)
            };
            if !exact_twin_takeover && !is_failed_twin_retry {
                let is_stale_update = guard.latest_prompts.is_stale_update_timestamp(
                    session_key,
                    authoritative_updated_at,
                    now,
                );
                if is_stale_update
                    || guard
                        .latest_prompts
                        .matches_update_echo(session_key, hash, now)
                {
                    guard.completed.record(event_key.to_string());
                    return LeadershipAcquisition::AlreadyCompleted;
                }
                // 5. Non-exact in-flight fallback coalescing: require the session watermark to
                //    exist (failing closed on capacity eviction or short TTL), match
                //    `leader.leader_id == highest_id` exactly (preventing an out-of-order older
                //    in-flight leader with a higher `leader_id` from swallowing newer turns), and
                //    ensure the leader itself is not strictly older than `highest_ts`.
                if let Some((highest_id, highest_ts)) = guard
                    .latest_prompts
                    .active_session_watermarks(session_key, now)
                    && let Some(rx) = guard
                        .in_flight_prompts
                        .get(&(session_key.to_string(), hash))
                        .and_then(|leaders| {
                            leaders.iter().rev().find(|leader| {
                                leader.leader_id == highest_id
                                    && !is_strictly_older_timestamp(
                                        leader
                                            .has_authoritative_updated_at
                                            .then_some(leader.updated_at),
                                        highest_ts,
                                    )
                            })
                        })
                        .map(|leader| leader.rx.clone())
                {
                    *guard
                        .in_flight_waiters
                        .entry(session_key.to_string())
                        .or_insert(0) += 1;
                    return LeadershipAcquisition::WaitForLeader {
                        rx,
                        allow_stale_takeover: false,
                        _waiter_guard: WaiterGuard {
                            state: Arc::clone(&self.dedupe),
                            session_key: session_key.to_string(),
                        },
                    };
                }
            }
        }
        guard.next_leader_id = guard.next_leader_id.saturating_add(1);
        let leader_id = guard.next_leader_id;
        let (tx, rx) = watch::channel(None);
        guard.in_flight.insert(event_key.to_string(), rx.clone());
        if let Some(hash) = prompt_hash {
            guard.latest_prompts.record_admitted(
                session_key.to_string(),
                leader_id,
                authoritative_updated_at,
                now,
            );
            guard
                .in_flight_prompts
                .entry((session_key.to_string(), hash))
                .or_default()
                .push(InFlightPromptLeader {
                    leader_id,
                    updated_at: event_updated_at,
                    has_authoritative_updated_at,
                    from_update_fallback: is_update_fallback,
                    rx,
                });
        }
        LeadershipAcquisition::Acquired(InFlightGuard {
            state: Arc::clone(&self.dedupe),
            event_key: event_key.to_string(),
            session_key: session_key.to_string(),
            prompt_hash,
            event_updated_at,
            has_authoritative_updated_at,
            from_update_fallback: is_update_fallback,
            leader_id,
            tx: Some(tx),
            committed: false,
        })
    }
}

/// Returns `true` when a live `AgentSession` subscription event requires an immediate Dispatch
/// acknowledgement:
/// - `source == EventSource::Subscription` (excludes catch-up replays)
/// - non-terminal session status (`complete`, `error`, `canceled`, `stale` are excluded)
/// - `created`/`create`, `prompted`, or `updated`/`update` carrying a non-empty prompt body
pub fn should_ack_agent_session_event(event: &NormalizedLinearEvent) -> bool {
    if event.resource != ResourceKind::AgentSession || event.source != EventSource::Subscription {
        return false;
    }
    if is_delete_or_remove_action(&event.action) {
        return false;
    }
    if let Some(snapshot) = event.agent_session.as_ref()
        && is_terminal_agent_session_status(snapshot.status.as_deref())
    {
        return false;
    }
    if is_create_action(&event.action) || is_prompted_action(&event.action) {
        return true;
    }
    let is_update =
        event.action.eq_ignore_ascii_case("update") || event.action.eq_ignore_ascii_case("updated");
    if is_update {
        return event
            .agent_session
            .as_ref()
            .and_then(|s| s.prompt_body.as_deref())
            .is_some_and(|p| !p.trim().is_empty());
    }
    false
}

/// Formats a truthful, concise Linear `AgentActivity` payload reflecting the agent's current
/// availability so Linear never marks busy, paused, or offline agents unresponsive.
///
/// Uses `AgentActivityKind::Thought` (ephemeral when immediately starting, non-ephemeral when
/// queued/paused/offline) rather than `Response`, because Linear's Agent API treats `response` as
/// completing the session turn.
pub fn format_availability_ack(
    availability: &AgentAvailability,
) -> (AgentActivityKind, bool, String) {
    match availability {
        AgentAvailability::Available => (
            AgentActivityKind::Thought,
            true,
            "Request received — starting work now.".to_string(),
        ),
        AgentAvailability::Busy {
            active_ticket_id,
            queue_depth,
        } => {
            let ticket = active_ticket_id.trim();
            let pos = queue_depth.saturating_add(1);
            let msg = if ticket.is_empty() {
                format!("Request received and queued (queue position {pos}).")
            } else {
                format!(
                    "Request received and queued behind active ticket {ticket} (queue position {pos})."
                )
            };
            (AgentActivityKind::Thought, false, msg)
        }
        AgentAvailability::Paused { reason } => {
            let msg = match reason.as_deref().map(str::trim).filter(|r| !r.is_empty()) {
                Some(r) => format!(
                    "Request received, but this agent is currently paused ({r}). Your request has been queued until the agent resumes."
                ),
                None => "Request received, but this agent is currently paused. Your request has been queued until the agent resumes.".to_string(),
            };
            (AgentActivityKind::Thought, false, msg)
        }
        AgentAvailability::Offline => (
            AgentActivityKind::Thought,
            false,
            "Request received, but this agent is currently offline. Your request has been recorded and will be handled once the agent reconnects.".to_string(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn availability_ack_messages_are_truthful_and_keep_session_open() {
        let (kind, ephemeral, body) = format_availability_ack(&AgentAvailability::Available);
        assert_eq!(kind, AgentActivityKind::Thought);
        assert!(ephemeral);
        assert!(body.contains("starting work"));

        let (kind, ephemeral, body) = format_availability_ack(&AgentAvailability::Busy {
            active_ticket_id: "TCK-42".into(),
            queue_depth: 2,
        });
        assert_eq!(kind, AgentActivityKind::Thought);
        assert!(!ephemeral);
        assert!(body.contains("TCK-42"));
        assert!(body.contains("queue position 3"));

        let (kind, ephemeral, body) = format_availability_ack(&AgentAvailability::Paused {
            reason: Some("maintenance window".into()),
        });
        assert_eq!(kind, AgentActivityKind::Thought);
        assert!(!ephemeral);
        assert!(body.contains("paused"));
        assert!(body.contains("maintenance window"));

        let (kind, ephemeral, body) = format_availability_ack(&AgentAvailability::Offline);
        assert_eq!(kind, AgentActivityKind::Thought);
        assert!(!ephemeral);
        assert!(body.contains("offline"));
    }
}
