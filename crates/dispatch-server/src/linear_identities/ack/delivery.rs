//! Live session event handling, acknowledgement delivery, and latency receipts.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, OrgId};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant as TokioInstant, timeout_at};

use crate::linear_identities::LinearIdentityError;
use crate::linear_identities::graphql::{AgentActivityKind, CreateAgentActivityInput};
use crate::linear_identities::routing::sha256_bytes;
use crate::linear_subscriptions::{
    AgentActivityAckResult, AgentSessionLatencyMeasurement, EventSource, NormalizedLinearEvent,
    ResourceKind, is_create_action, is_prompted_action,
};

use super::availability::{AgentAvailability, format_availability_ack};
use super::eligibility::should_ack_agent_session_event;
use super::service::{AgentSessionAckService, LeadershipAcquisition};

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

impl AgentSessionAckService {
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
}
