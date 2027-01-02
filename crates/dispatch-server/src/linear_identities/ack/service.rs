//! Acknowledgement service state, leader selection, and in-flight guards.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use chrono::{DateTime, Utc};
use dispatch_core::OrgId;
use tokio::sync::watch;

use crate::linear_identities::LinearIdentityError;
use crate::linear_identities::config::LinearIdentitiesConfig;
use crate::linear_identities::graphql::LinearAgentGraphqlClient;
use crate::linear_identities::oauth::{LinearAgentTokenStore, LinearOAuthClient};
use crate::linear_identities::registry::LinearIdentityRegistry;
use crate::linear_subscriptions::DedupeCache;

use super::availability::AgentAvailabilityProvider;
use super::failed_twins::FailedTwinCache;
use super::prompt_cache::{LatestSessionPromptCache, is_strictly_older_timestamp};

struct InFlightPromptLeader {
    leader_id: u64,
    updated_at: DateTime<Utc>,
    has_authoritative_updated_at: bool,
    from_update_fallback: bool,
    rx: watch::Receiver<Option<bool>>,
}

type InFlightPromptMap = HashMap<(String, [u8; 32]), Vec<InFlightPromptLeader>>;

pub(super) struct AckDedupeState {
    pub(super) completed: DedupeCache,
    completed_update_twins: DedupeCache,
    completed_prompt_twins: DedupeCache,
    failed_authoritative_twins: FailedTwinCache,
    latest_prompts: LatestSessionPromptCache,
    in_flight: HashMap<String, watch::Receiver<Option<bool>>>,
    in_flight_prompts: InFlightPromptMap,
    in_flight_waiters: HashMap<String, usize>,
    next_leader_id: u64,
}

pub(super) struct WaiterGuard {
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

pub(super) struct InFlightGuard {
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
    pub(super) fn commit(mut self) {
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

pub(super) enum LeadershipAcquisition {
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
    pub(super) config: LinearIdentitiesConfig,
    pub(super) registry: LinearIdentityRegistry,
    pub(super) token_store: Arc<dyn LinearAgentTokenStore>,
    pub(super) oauth_client: Arc<LinearOAuthClient>,
    pub(super) graphql_client: Arc<dyn LinearAgentGraphqlClient>,
    pub(super) availability: Arc<dyn AgentAvailabilityProvider>,
    pub(super) dedupe: Arc<Mutex<AckDedupeState>>,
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

    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_acquire_leadership(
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
