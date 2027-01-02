//! Immediate `<2s` Dispatch-side `AgentSession` acknowledgement service.
//!
//! Consumes live inbound `AgentSession` subscription events (`created`, `prompted`, or `updated`
//! with a newly changed prompt), queries the agent's current availability (`Available`, `Busy`,
//! `Paused`, `Offline`), and dispatches a truthful `agentActivityCreate` mutation using the target
//! agent's own `actor=app` OAuth token within a strict `<1500ms` default deadline (inside the `<2s`
//! SLA budget).
//!
//! Duplicate deliveries (e.g., WebSocket reconnect replays or unchanged persisted prompts on status
//! transitions) are suppressed idempotently in bounded
//! [`DedupeCache`](crate::linear_subscriptions::DedupeCache) instances, while concurrent in-flight
//! deliveries coalesce on the leader's outcome so a transient failure never silently drops a retry.

mod availability;
mod delivery;
mod eligibility;
mod failed_twins;
mod prompt_cache;
mod service;

pub use availability::{
    AgentAvailability, AgentAvailabilityProvider, InMemoryAgentAvailabilityProvider,
    format_availability_ack,
};
pub use delivery::{AgentSessionAckOutcome, AgentSessionAckReceipt};
pub use eligibility::should_ack_agent_session_event;
pub use service::AgentSessionAckService;

#[cfg(test)]
mod tests;
