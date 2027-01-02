//! Agent availability providers and the acknowledgement text for each state.

use std::collections::HashMap;
use std::sync::RwLock;

use async_trait::async_trait;
use dispatch_core::{AgentId, OrgId};
use serde::{Deserialize, Serialize};

use crate::linear_identities::LinearIdentityError;
use crate::linear_identities::graphql::AgentActivityKind;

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
