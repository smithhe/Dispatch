//! Immediate `<2s` Dispatch-side `AgentSession` acknowledgement service.
//!
//! Consumes inbound `AgentSession` events (`created`, `prompted`, or `updated` with a new prompt),
//! queries the agent's current availability (`Available`, `Busy`, `Paused`, `Offline`), and
//! dispatches a truthful `agentActivityCreate` mutation using the target agent's own `actor=app`
//! OAuth token within a strict `<1500ms` default HTTP timeout (inside the `<2s` SLA budget).
//!
//! Duplicate deliveries (e.g., WebSocket reconnect replays) are suppressed idempotently by
//! `(session_id, event_dedupe_key)` in a bounded [`DedupeCache`].

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, OrgId};
use serde::{Deserialize, Serialize};
use tokio::time::timeout;

use crate::linear_subscriptions::{
    AgentActivityAckResult, AgentSessionLatencyMeasurement, DedupeCache, NormalizedLinearEvent,
    ResourceKind, is_create_action, is_prompted_action,
};

use super::LinearIdentityError;
use super::config::LinearIdentitiesConfig;
use super::graphql::{AgentActivityKind, CreateAgentActivityInput, LinearAgentGraphqlClient};
use super::oauth::{LinearAgentTokenStore, LinearOAuthClient};
use super::registry::LinearIdentityRegistry;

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

struct AckDedupeState {
    completed: DedupeCache,
    in_flight: HashSet<String>,
}

struct InFlightGuard {
    state: Arc<Mutex<AckDedupeState>>,
    key: String,
    committed: bool,
}

impl InFlightGuard {
    fn commit(mut self) {
        let mut guard = self.state.lock().expect("lock poisoned");
        guard.in_flight.remove(&self.key);
        guard.completed.record(self.key.clone());
        self.committed = true;
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if !self.committed
            && let Ok(mut guard) = self.state.lock()
        {
            guard.in_flight.remove(&self.key);
        }
    }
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
            in_flight: HashSet::new(),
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

    /// Processes an inbound [`NormalizedLinearEvent`] and, if it is a newly created, prompted, or
    /// prompt-bearing updated `AgentSession` for a registered enabled agent, immediately sends an
    /// `agentActivityCreate` acknowledgement within the configured `<2s` SLA budget.
    pub async fn handle_event(
        &self,
        org_id: &OrgId,
        event: &NormalizedLinearEvent,
    ) -> Result<AgentSessionAckOutcome, LinearIdentityError> {
        if event.resource != ResourceKind::AgentSession {
            return Ok(AgentSessionAckOutcome::Ignored {
                reason: format!(
                    "resource `{}` is not an AgentSession",
                    event.resource.as_str()
                ),
            });
        }
        if !should_ack_agent_session_event(event) {
            return Ok(AgentSessionAckOutcome::Ignored {
                reason: format!(
                    "AgentSession action `{}` without a new prompt does not require an ack",
                    event.action
                ),
            });
        }

        let Some(snapshot) = event.agent_session.as_ref() else {
            return Ok(AgentSessionAckOutcome::Ignored {
                reason: "AgentSession event missing typed snapshot metadata".to_string(),
            });
        };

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

        let session_id = event.entity_id.trim().to_string();
        if session_id.is_empty() {
            return Err(LinearIdentityError::InvalidField {
                field: "session_id",
                reason: "AgentSession entity_id must not be empty".to_string(),
            });
        }

        let composite_dedupe_key = format!("{session_id}:{}", event.dedupe_key);
        let in_flight_guard = {
            let mut guard = self.dedupe.lock().expect("lock poisoned");
            let now = std::time::Instant::now();
            if guard.completed.contains_at(&composite_dedupe_key, now)
                || guard.in_flight.contains(&composite_dedupe_key)
            {
                return Ok(AgentSessionAckOutcome::DuplicateSuppressed {
                    session_id,
                    event_dedupe_key: event.dedupe_key.clone(),
                });
            }
            guard.in_flight.insert(composite_dedupe_key.clone());
            InFlightGuard {
                state: Arc::clone(&self.dedupe),
                key: composite_dedupe_key,
                committed: false,
            }
        };

        let ack_timeout = self.config.ack_http_timeout;
        let agent_id = identity.agent_id.clone();

        // Bound availability lookup, token resolution/refresh, and GraphQL ack RPC within `ack_http_timeout`.
        let execution = async {
            let availability = self.availability.availability(org_id, &agent_id).await?;
            let (activity_kind, ephemeral, ack_body) = format_availability_ack(&availability);
            let token = self
                .oauth_client
                .get_valid_access_token(self.token_store.as_ref(), org_id, &agent_id, Utc::now())
                .await?;
            let created = self
                .graphql_client
                .create_agent_activity_raw(
                    &token.access_token,
                    &CreateAgentActivityInput {
                        agent_session_id: session_id.clone(),
                        kind: activity_kind,
                        body: ack_body.clone(),
                        ephemeral,
                    },
                    Some(ack_timeout),
                )
                .await?;
            Ok::<_, LinearIdentityError>((availability, activity_kind, ack_body, created))
        };

        let (availability, activity_kind, ack_body, created) =
            match timeout(ack_timeout, execution).await {
                Ok(result) => result?,
                Err(_) => {
                    return Err(LinearIdentityError::AckTimeout {
                        session_id,
                        timeout: ack_timeout,
                    });
                }
            };

        // Mark completed in the bounded dedupe cache only after Linear accepts the ack.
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
                session_id,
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
}

/// Returns `true` when an `AgentSession` event requires an immediate Dispatch acknowledgement:
/// - `created` / `create`
/// - `prompted`
/// - `updated` / `update` carrying a non-empty prompt body
pub fn should_ack_agent_session_event(event: &NormalizedLinearEvent) -> bool {
    if event.resource != ResourceKind::AgentSession {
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
            (AgentActivityKind::Response, false, msg)
        }
        AgentAvailability::Offline => (
            AgentActivityKind::Response,
            false,
            "Request received, but this agent is currently offline. Your request has been recorded and will be handled once the agent reconnects.".to_string(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn availability_ack_messages_are_truthful_and_concise() {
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

        let (kind, _, body) = format_availability_ack(&AgentAvailability::Paused {
            reason: Some("maintenance window".into()),
        });
        assert_eq!(kind, AgentActivityKind::Response);
        assert!(body.contains("paused"));
        assert!(body.contains("maintenance window"));

        let (kind, _, body) = format_availability_ack(&AgentAvailability::Offline);
        assert_eq!(kind, AgentActivityKind::Response);
        assert!(body.contains("offline"));
    }
}
