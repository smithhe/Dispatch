//! Tests for availability acknowledgement messages and activity kinds.

use crate::linear_identities::graphql::AgentActivityKind;

use super::availability::{AgentAvailability, format_availability_ack};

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
