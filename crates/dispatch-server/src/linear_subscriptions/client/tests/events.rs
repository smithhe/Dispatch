//! Unit tests for default subscription specs and event payload extraction.

use std::time::Instant;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::json;

use crate::linear_subscriptions::{
    AgentSessionSchemaReport, NormalizedLinearEvent, ResourceKind, ResourceWatermarks,
    is_create_action,
};

use super::super::catchup_state::{
    AGENT_SESSION_CATCHUP_RESOURCES, CORE_CATCHUP_RESOURCES, FloorSource, UnseenFloor,
    UnseenResourceFloors, record_disconnect_floor,
};
use super::super::events::{extract_subscription_events, extract_subscription_events_detailed};
use super::super::operations::{
    build_agent_subscription_probe_operations, default_agent_session_subscription_for_field,
    default_agent_session_subscriptions, default_linear_subscription_for_field,
    default_linear_subscriptions,
};
use super::super::query_parser::inferred_resubscribe_resources;
use super::super::types::SubscriptionOperation;

#[test]
fn default_subscriptions_cover_issues_comments_and_projects() {
    let ops = default_linear_subscriptions();
    assert_eq!(ops.len(), 6);
    let ids: Vec<&str> = ops.iter().map(|op| op.id.as_str()).collect();
    assert_eq!(
        ids,
        vec![
            "issue-created",
            "issue-updated",
            "comment-created",
            "comment-updated",
            "project-created",
            "project-updated",
        ]
    );
}

#[test]
fn extracts_direct_entity_linear_subscription_payloads_and_actions() {
    let observed = Utc::now();
    let issue_payload = json!({
        "data": {
            "issueCreated": {
                "id": "iss-42",
                "createdAt": "2026-06-01T10:00:00.000Z",
                "updatedAt": "2026-06-01T10:00:00.000Z",
                "state": { "id": "st-1", "name": "Todo", "type": "unstarted" },
                "assignee": null,
                "delegate": { "id": "app-1" },
                "project": { "id": "prj-1" },
                "team": { "id": "tm-1" }
            }
        }
    });
    let issue_events = extract_subscription_events("issue-created", &issue_payload, observed);
    assert_eq!(issue_events.len(), 1);
    assert_eq!(issue_events[0].resource, ResourceKind::Issue);
    assert_eq!(issue_events[0].action, "create");
    assert_eq!(issue_events[0].entity_id, "iss-42");
    assert!(
        issue_events[0]
            .field_shape
            .contains(&"delegate".to_string())
    );
    assert!(issue_events[0].field_shape.contains(&"state".to_string()));

    let project_payload = json!({
        "data": {
            "projectUpdated": {
                "id": "prj-9",
                "createdAt": "2026-06-01T09:00:00.000Z",
                "updatedAt": "2026-06-01T10:05:00.000Z",
                "status": { "id": "ps-2", "name": "In Progress", "type": "started" }
            }
        }
    });
    let project_events = extract_subscription_events("project-updated", &project_payload, observed);
    assert_eq!(project_events.len(), 1);
    assert_eq!(project_events[0].resource, ResourceKind::Project);
    assert_eq!(project_events[0].action, "update");
    assert_eq!(project_events[0].entity_id, "prj-9");
    assert!(
        project_events[0]
            .field_shape
            .contains(&"status".to_string())
    );

    let comment_payload = json!({
        "data": {
            "commentUpdated": {
                "id": "cmt-7",
                "createdAt": "2026-06-01T10:00:00.000Z",
                "updatedAt": "2026-06-01T10:06:00.000Z",
                "issue": { "id": "iss-42" }
            }
        }
    });
    let comment_events = extract_subscription_events("comment-updated", &comment_payload, observed);
    assert_eq!(comment_events.len(), 1);
    assert_eq!(comment_events[0].resource, ResourceKind::Comment);
    assert_eq!(comment_events[0].action, "update");
    assert_eq!(comment_events[0].entity_id, "cmt-7");
}

#[test]
fn envelope_with_event_id_uses_canonical_cross_source_dedupe_key_and_entity_created_at() {
    let observed = DateTime::parse_from_rfc3339("2026-06-01T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let created = DateTime::parse_from_rfc3339("2026-06-01T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc);

    let payload = json!({
        "data": {
            "commentCreated": {
                "eventId": "evt-linear-999",
                "action": "create",
                "type": "Comment",
                "data": {
                    "id": "cmt-99",
                    "createdAt": "2026-06-01T10:00:00Z"
                }
            }
        }
    });
    let extracted = extract_subscription_events_detailed("comment-created", &payload, observed);
    assert_eq!(extracted.len(), 1);
    assert!(extracted[0].has_server_timestamp);
    assert_eq!(extracted[0].event.updated_at, created);
    assert_eq!(
        extracted[0].event.dedupe_key,
        NormalizedLinearEvent::build_dedupe_key(ResourceKind::Comment, "cmt-99", created)
    );
    assert_eq!(
        extracted[0].secondary_dedupe_key.as_deref(),
        Some("event_id:evt-linear-999")
    );

    let missing_ts = json!({
        "data": {
            "issueUpdated": {
                "id": "iss-no-ts"
            }
        }
    });
    let extracted_no_ts =
        extract_subscription_events_detailed("issue-updated", &missing_ts, observed);
    assert_eq!(extracted_no_ts.len(), 1);
    assert!(!extracted_no_ts[0].has_server_timestamp);
    assert_eq!(extracted_no_ts[0].event.updated_at, observed);

    // Envelope-level `updatedAt` must win over immutable `entity.createdAt`.
    let envelope_updated = DateTime::parse_from_rfc3339("2026-06-01T11:30:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let update_envelope = json!({
        "data": {
            "issueUpdated": {
                "eventId": "evt-2",
                "action": "update",
                "type": "Issue",
                "updatedAt": "2026-06-01T11:30:00Z",
                "data": {
                    "id": "iss-55",
                    "createdAt": "2026-06-01T10:00:00Z"
                }
            }
        }
    });
    let extracted_upd =
        extract_subscription_events_detailed("issue-updated", &update_envelope, observed);
    assert_eq!(extracted_upd.len(), 1);
    assert_eq!(extracted_upd[0].event.updated_at, envelope_updated);
    assert_eq!(
        extracted_upd[0].event.dedupe_key,
        NormalizedLinearEvent::build_dedupe_key(ResourceKind::Issue, "iss-55", envelope_updated)
    );

    // Exact root field lookup must not match nested field names like `id` or `team`.
    assert!(default_linear_subscription_for_field("issueUpdated").is_some());
    assert!(default_linear_subscription_for_field("id").is_none());
    assert!(default_linear_subscription_for_field("team").is_none());
}

#[test]
fn extracts_agent_session_and_agent_activity_subscription_events() {
    let observed = Utc::now();
    let created_payload = json!({
        "data": {
            "agentSessionCreated": {
                "id": "as-100",
                "createdAt": "2026-06-01T10:00:00.000Z",
                "updatedAt": "2026-06-01T10:00:00.000Z",
                "status": "pending",
                "issue": { "id": "iss-9" },
                "appUser": { "id": "app-1" },
                "creator": { "id": "usr-1" }
            }
        }
    });
    let created_events =
        extract_subscription_events("agent-session-created", &created_payload, observed);
    assert_eq!(created_events.len(), 1);
    assert_eq!(created_events[0].resource, ResourceKind::AgentSession);
    assert_eq!(created_events[0].action, "create");
    assert_eq!(created_events[0].entity_id, "as-100");
    assert!(created_events[0].field_shape.contains(&"status".into()));

    let prompted_payload = json!({
        "data": {
            "agentSessionPrompted": {
                "id": "as-100",
                "updatedAt": "2026-06-01T10:00:02.000Z",
                "status": "active"
            }
        }
    });
    let prompted_events =
        extract_subscription_events("agent-session-prompted", &prompted_payload, observed);
    assert_eq!(prompted_events.len(), 1);
    assert_eq!(prompted_events[0].resource, ResourceKind::AgentSession);
    assert_eq!(prompted_events[0].action, "prompted");

    let activity_payload = json!({
        "data": {
            "agentActivityCreated": {
                "id": "aa-200",
                "createdAt": "2026-06-01T10:00:03.000Z",
                "updatedAt": "2026-06-01T10:00:03.000Z",
                "ephemeral": true,
                "agentSession": { "id": "as-100" }
            }
        }
    });
    let activity_events =
        extract_subscription_events("agent-activity-created", &activity_payload, observed);
    assert_eq!(activity_events.len(), 1);
    assert_eq!(activity_events[0].resource, ResourceKind::AgentActivity);
    assert_eq!(activity_events[0].action, "create");
    assert_eq!(activity_events[0].entity_id, "aa-200");

    let defaults = default_agent_session_subscriptions();
    assert_eq!(defaults.len(), 3);
    assert!(default_agent_session_subscription_for_field("agentSessionCreated").is_some());
    assert!(default_agent_session_subscription_for_field("agentSessionUpdated").is_some());
    assert!(default_agent_session_subscription_for_field("agentActivityCreated").is_some());
    let prompted_default = default_agent_session_subscription_for_field("agentSessionPrompted")
        .expect("agentSessionPrompted default fallback");
    assert_eq!(prompted_default.id, "agent-session-prompted");
    assert!(prompted_default.payload.query.contains("createdAt"));
    assert!(prompted_default.payload.query.contains("updatedAt"));

    // `agentSessionPrompted` carries a `:prompted` dedupe discriminator so a sibling
    // `agentSessionUpdated` event with the same `updatedAt` never suppresses it.
    let update_same_ts = json!({
        "data": {
            "agentSessionUpdated": {
                "id": "as-100",
                "createdAt": "2026-06-01T10:00:00.000Z",
                "updatedAt": "2026-06-01T10:00:02.000Z",
                "status": "active"
            }
        }
    });
    let update_events =
        extract_subscription_events("agent-session-updated", &update_same_ts, observed);
    assert_ne!(prompted_events[0].dedupe_key, update_events[0].dedupe_key);
    assert!(prompted_events[0].dedupe_key.ends_with(":prompted"));

    // Two distinct `agentSessionPrompted` envelopes sharing `updatedAt` with different
    // `eventId`s must produce distinct primary dedupe keys so neither suppresses the other.
    let prompted_env_1 = json!({
        "data": {
            "agentSessionEvent": {
                "action": "prompted",
                "type": "AgentSession",
                "eventId": "evt-prompt-1",
                "data": {
                    "id": "as-100",
                    "createdAt": "2026-06-01T10:00:00.000Z",
                    "updatedAt": "2026-06-01T10:00:02.000Z"
                }
            }
        }
    });
    let prompted_env_2 = json!({
        "data": {
            "agentSessionEvent": {
                "action": "prompted",
                "type": "AgentSession",
                "eventId": "evt-prompt-2",
                "data": {
                    "id": "as-100",
                    "createdAt": "2026-06-01T10:00:00.000Z",
                    "updatedAt": "2026-06-01T10:00:02.000Z"
                }
            }
        }
    });
    let p1 = extract_subscription_events_detailed("sub", &prompted_env_1, observed);
    let p2 = extract_subscription_events_detailed("sub", &prompted_env_2, observed);
    assert_ne!(p1[0].event.dedupe_key, p2[0].event.dedupe_key);
    assert_eq!(
        p1[0].event.dedupe_key,
        "agent_session:as-100:prompted:evt-prompt-1"
    );
    assert_eq!(
        p2[0].event.dedupe_key,
        "agent_session:as-100:prompted:evt-prompt-2"
    );
    assert!(p1[0].secondary_dedupe_key.is_none());
    assert!(p2[0].secondary_dedupe_key.is_none());

    // A timestamp-less `prompted` envelope replay with the same `eventId` at two different
    // `observed_at` timestamps must still produce the exact same dedupe key.
    let prompted_no_ts = json!({
        "data": {
            "agentSessionEvent": {
                "action": "prompted",
                "type": "AgentSession",
                "eventId": "evt-no-ts",
                "data": { "id": "as-100" }
            }
        }
    });
    let replay_a = extract_subscription_events_detailed("sub", &prompted_no_ts, observed);
    let replay_b = extract_subscription_events_detailed(
        "sub",
        &prompted_no_ts,
        observed + ChronoDuration::seconds(2),
    );
    assert_eq!(replay_a[0].event.dedupe_key, replay_b[0].event.dedupe_key);

    // Hyphenated IDs and root-field-only query extraction avoid nested-field misclassification.
    let activity_op = SubscriptionOperation::new(
        "agent-activity-created",
        "subscription { agentActivityCreated { id createdAt } }",
    );
    assert!(
        inferred_resubscribe_resources(Some(&activity_op), None, AGENT_SESSION_CATCHUP_RESOURCES)
            .is_empty()
    );
    let session_op = SubscriptionOperation::new(
        "agent-session-created",
        "subscription { agentSessionCreated { id activities { id } } }",
    );
    assert_eq!(
        inferred_resubscribe_resources(Some(&session_op), None, AGENT_SESSION_CATCHUP_RESOURCES),
        vec![ResourceKind::AgentSession]
    );
    let issue_with_nested_project = SubscriptionOperation::new(
        "sub-1",
        "subscription { issueUpdated { id updatedAt project { id } } }",
    );
    assert_eq!(
        inferred_resubscribe_resources(
            Some(&issue_with_nested_project),
            None,
            CORE_CATCHUP_RESOURCES,
        ),
        vec![ResourceKind::Issue]
    );
    let multi_root = SubscriptionOperation::new(
        "issue-and-comment",
        "subscription { issueUpdated { id } commentCreated { id } }",
    );
    assert_eq!(
        inferred_resubscribe_resources(Some(&multi_root), None, CORE_CATCHUP_RESOURCES),
        CORE_CATCHUP_RESOURCES.to_vec()
    );

    // Leading fragment definitions, multi-operation documents, and misleading operation IDs
    // must classify strictly from the target subscription's single root field.
    let misleading_id = SubscriptionOperation::new(
        "agent-activity-monitor",
        "subscription { issueUpdated { id updatedAt } }",
    );
    assert_eq!(
        inferred_resubscribe_resources(Some(&misleading_id), None, AGENT_SESSION_CATCHUP_RESOURCES),
        vec![ResourceKind::Issue]
    );
    let leading_fragment = SubscriptionOperation::new(
        "sub-1",
        "fragment IssueRef on Comment { issue { id } } subscription { commentCreated { ...IssueRef } }",
    );
    assert_eq!(
        inferred_resubscribe_resources(Some(&leading_fragment), None, CORE_CATCHUP_RESOURCES),
        vec![ResourceKind::Comment]
    );
    let mut multi_op_named = SubscriptionOperation::new(
        "sub-1",
        "query Warmup { issues { id } } subscription WatchComments { commentCreated { id } }",
    );
    multi_op_named.payload.operation_name = Some("WatchComments".into());
    assert_eq!(
        inferred_resubscribe_resources(Some(&multi_op_named), None, CORE_CATCHUP_RESOURCES),
        vec![ResourceKind::Comment]
    );
    let multi_op_unnamed = SubscriptionOperation::new(
        "sub-1",
        "query Warmup { issues { id } } subscription WatchComments { commentCreated { id } }",
    );
    assert_eq!(
        inferred_resubscribe_resources(Some(&multi_op_unnamed), None, CORE_CATCHUP_RESOURCES),
        CORE_CATCHUP_RESOURCES.to_vec()
    );

    // `record_disconnect_floor` clamps unseen target resources against sibling `live_min` from
    // full `tracked_resources`, while only writing pending floors for `target_resources`.
    let sibling_live_ts = observed - ChronoDuration::seconds(30);
    let skewed_unseen_ts = observed + ChronoDuration::seconds(10);
    let mut live_wm = ResourceWatermarks::default();
    live_wm.observe(ResourceKind::Comment, sibling_live_ts);
    let mut unseen = UnseenResourceFloors::default();
    unseen.set(
        ResourceKind::Issue,
        Some(UnseenFloor {
            ts: skewed_unseen_ts,
            source: FloorSource::LocalFallback,
            captured_at: Instant::now(),
        }),
    );
    let mut pending = ResourceWatermarks::default();
    record_disconnect_floor(
        &mut pending,
        &live_wm,
        &unseen,
        CORE_CATCHUP_RESOURCES,
        &[ResourceKind::Issue],
    );
    assert_eq!(pending.issues, Some(sibling_live_ts));
    assert!(pending.comments.is_none());
    assert!(pending.projects.is_none());

    // `build_agent_subscription_probe_operations` validates selections against introspected
    // fields (including `{ id }` object fields when present, omitting speculative `updatedAt`
    // when absent on `AgentActivity`, and falling back to `{ id }` for envelope return types).
    let probe_schema = AgentSessionSchemaReport {
        viewer_is_app: Some(true),
        agent_subscription_fields: vec![
            crate::linear_subscriptions::IntrospectedField {
                name: "agentSessionCreated".into(),
                description: None,
                return_type: "AgentSession!".into(),
                arg_names: vec![],
            },
            crate::linear_subscriptions::IntrospectedField {
                name: "agentActivityCreated".into(),
                description: None,
                return_type: "AgentActivity!".into(),
                arg_names: vec![],
            },
            crate::linear_subscriptions::IntrospectedField {
                name: "agentSessionEvent".into(),
                description: None,
                return_type: "AgentSessionEventPayload!".into(),
                arg_names: vec![],
            },
        ],
        agent_query_fields: vec![],
        agent_mutation_fields: vec![],
        agent_session_type_fields: vec![
            "id".into(),
            "createdAt".into(),
            "status".into(),
            "issue".into(),
        ],
        agent_activity_type_fields: vec![
            "id".into(),
            "createdAt".into(),
            "ephemeral".into(),
            "agentSession".into(),
        ],
        graphql_errors: vec![],
    };
    let probe_ops = build_agent_subscription_probe_operations(&probe_schema);
    assert_eq!(probe_ops.len(), 3);
    assert!(
        probe_ops[0]
            .1
            .payload
            .query
            .contains("{ id createdAt status issue { id assignee { id } delegate { id } } }")
    );
    assert!(!probe_ops[0].1.payload.query.contains("updatedAt"));
    assert!(
        probe_ops[1]
            .1
            .payload
            .query
            .contains("{ id createdAt ephemeral agentSession { id } }")
    );
    assert!(!probe_ops[1].1.payload.query.contains("updatedAt"));
    assert!(probe_ops[2].1.payload.query.contains("{ id }"));

    // Envelope payloads using Linear's `"created"` action normalize to `"create"`.
    let envelope_created = json!({
        "data": {
            "agentSessionEvent": {
                "action": "created",
                "type": "AgentSession",
                "data": {
                    "id": "as-env-1",
                    "createdAt": "2026-06-01T10:00:05.000Z",
                    "updatedAt": "2026-06-01T10:00:05.000Z",
                    "status": "pending"
                }
            }
        }
    });
    let env_events =
        extract_subscription_events("agent-session-event", &envelope_created, observed);
    assert_eq!(env_events.len(), 1);
    assert_eq!(env_events[0].resource, ResourceKind::AgentSession);
    assert_eq!(env_events[0].action, "create");
    assert!(is_create_action(&env_events[0].action));

    // Direct `AgentSession` payloads selecting Linear's `type: "commentThread"` must stay
    // classified as `AgentSession` rather than being misclassified as `Comment`.
    let direct_with_type = json!({
        "data": {
            "agentSessionCreated": {
                "id": "as-typed-1",
                "type": "commentThread",
                "createdAt": "2026-06-01T10:00:06.000Z",
                "updatedAt": "2026-06-01T10:00:06.000Z",
                "status": "pending"
            }
        }
    });
    let typed_events =
        extract_subscription_events("agent-session-created", &direct_with_type, observed);
    assert_eq!(typed_events.len(), 1);
    assert_eq!(typed_events[0].resource, ResourceKind::AgentSession);
    assert_eq!(typed_events[0].action, "create");
}

#[test]
fn update_payload_with_only_created_at_fails_closed_for_latency_authority() {
    use crate::linear_subscriptions::AgentSessionLatencyMeasurement;

    let created = DateTime::parse_from_rfc3339("2026-06-01T10:00:00.000Z")
        .unwrap()
        .with_timezone(&Utc);
    let observed = created + ChronoDuration::milliseconds(150);

    // Update payload omitting `updatedAt` while supplying `createdAt`:
    // dedupe/watermarks still use `createdAt` (`has_server_timestamp == true`),
    // but `has_updated_at == false` so non-creation latency measurements fail closed.
    let update_only_created = json!({
        "data": {
            "agentSessionUpdated": {
                "id": "as-upd-only-created",
                "createdAt": "2026-06-01T10:00:00.000Z",
                "status": "active"
            }
        }
    });
    let extracted = extract_subscription_events_detailed(
        "agent-session-updated",
        &update_only_created,
        observed,
    );
    assert_eq!(extracted.len(), 1);
    assert!(extracted[0].has_server_timestamp);
    assert!(extracted[0].event.has_server_timestamp);
    assert!(!extracted[0].event.has_updated_at);
    assert_eq!(extracted[0].event.updated_at, created);
    assert_eq!(extracted[0].event.created_at, Some(created));

    let measurement = AgentSessionLatencyMeasurement::from_event(&extracted[0].event);
    assert!(!measurement.has_authoritative_timestamp);
    assert!(!measurement.within_10s_sla);

    // Creation payload with only `createdAt` still has authoritative `createdAt`.
    let create_only_created = json!({
        "data": {
            "agentSessionCreated": {
                "id": "as-crt-only-created",
                "createdAt": "2026-06-01T10:00:00.000Z",
                "status": "pending"
            }
        }
    });
    let created_extracted = extract_subscription_events_detailed(
        "agent-session-created",
        &create_only_created,
        observed,
    );
    assert_eq!(created_extracted.len(), 1);
    assert!(created_extracted[0].event.has_server_timestamp);
    assert!(!created_extracted[0].event.has_updated_at);
    let create_measurement =
        AgentSessionLatencyMeasurement::from_event(&created_extracted[0].event);
    assert!(create_measurement.has_authoritative_timestamp);
    assert!(create_measurement.within_10s_sla);
}
