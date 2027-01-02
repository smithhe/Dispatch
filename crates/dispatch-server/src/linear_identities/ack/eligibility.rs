//! Subscription event filters for immediate session acknowledgements.

use crate::linear_identities::routing::{
    is_delete_or_remove_action, is_terminal_agent_session_status,
};
use crate::linear_subscriptions::{
    EventSource, NormalizedLinearEvent, ResourceKind, is_create_action, is_prompted_action,
};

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
