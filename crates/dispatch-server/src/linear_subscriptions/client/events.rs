//! Extraction and normalization of `graphql-transport-ws` `next` frames into Linear events.

use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::linear_subscriptions::{
    EventSource, NormalizedLinearEvent, ResourceKind,
    extract_agent_session_event_snapshot_with_envelope, extract_comment_event_snapshot,
    extract_issue_event_snapshot_with_envelope, is_create_action, is_prompted_action,
    json_field_shape,
};

pub(super) struct ExtractedEvent {
    pub(super) event: NormalizedLinearEvent,
    pub(super) has_server_timestamp: bool,
    pub(super) secondary_dedupe_key: Option<String>,
}

/// Normalizes a `graphql-transport-ws` `next` payload into one or more [`NormalizedLinearEvent`]s.
pub fn extract_subscription_events(
    operation_id: &str,
    payload: &Value,
    observed_at: DateTime<Utc>,
) -> Vec<NormalizedLinearEvent> {
    extract_subscription_events_detailed(operation_id, payload, observed_at)
        .into_iter()
        .map(|item| item.event)
        .collect()
}

pub(super) fn extract_subscription_events_detailed(
    operation_id: &str,
    payload: &Value,
    observed_at: DateTime<Utc>,
) -> Vec<ExtractedEvent> {
    let Some(data) = payload.get("data").and_then(Value::as_object) else {
        return Vec::new();
    };

    let mut events = Vec::new();
    for (root_field, value) in data {
        let Some(obj) = value.as_object() else {
            continue;
        };

        // Support both direct entity objects (`{ id, updatedAt, ... }`) and envelope objects
        // (`{ action, type, data: { id, updatedAt, ... } }`). Only treat `obj.type` as an
        // explicit resource type when `obj` is an envelope so entity fields like Linear's
        // `AgentSession.type` (`"commentThread"`) never misclassify the resource.
        let envelope_data = obj.get("data").and_then(Value::as_object);
        let entity = envelope_data.unwrap_or(obj);
        let explicit_type = envelope_data
            .is_some()
            .then(|| obj.get("type").and_then(Value::as_str))
            .flatten();

        let resource = infer_resource_kind(explicit_type, root_field);
        let action = obj
            .get("action")
            .and_then(Value::as_str)
            .map(normalize_action)
            .unwrap_or_else(|| infer_action(root_field).to_string());
        let entity_id = entity
            .get("id")
            .and_then(Value::as_str)
            .or_else(|| obj.get("id").and_then(Value::as_str))
            .unwrap_or(operation_id)
            .to_string();

        let created_at = entity
            .get("createdAt")
            .and_then(Value::as_str)
            .or_else(|| obj.get("createdAt").and_then(Value::as_str))
            .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
            .map(|dt| dt.with_timezone(&Utc));

        let parsed_updated_at = entity
            .get("updatedAt")
            .and_then(Value::as_str)
            .or_else(|| obj.get("updatedAt").and_then(Value::as_str))
            .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
            .map(|dt| dt.with_timezone(&Utc));

        let has_updated_at = parsed_updated_at.is_some();
        let server_timestamp = parsed_updated_at.or(created_at);

        let has_server_timestamp = server_timestamp.is_some();
        let updated_at = server_timestamp.unwrap_or(observed_at);

        // Always use the canonical cross-source dedupe key so live events with an envelope
        // `eventId` deduplicate cleanly against HTTP catch-up records, while distinguishing
        // `prompted` events (using a timestamp-independent `(resource, entity_id, event_id)` key
        // when an envelope `eventId` is present so same-timestamp distinct prompts never collapse
        // and timestamp-less replays of the same `eventId` still deduplicate).
        let envelope_event_id = obj
            .get("eventId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty());
        let canonical_key =
            NormalizedLinearEvent::build_dedupe_key(resource, &entity_id, updated_at);
        let (dedupe_key, secondary_dedupe_key) = if is_prompted_action(&action) {
            match envelope_event_id {
                Some(event_id) => (
                    format!("{}:{}:prompted:{event_id}", resource.as_str(), entity_id),
                    None,
                ),
                None => (format!("{canonical_key}:prompted"), None),
            }
        } else {
            (
                canonical_key,
                envelope_event_id.map(|id| format!("event_id:{id}")),
            )
        };

        let mut shape_value = Value::Object(entity.clone());
        if shape_value.as_object().is_none_or(|m| m.is_empty()) {
            shape_value = value.clone();
        }
        let entity_value = Value::Object(entity.clone());
        let envelope_ref = envelope_data.is_some().then_some(value);
        let issue = (resource == ResourceKind::Issue)
            .then(|| extract_issue_event_snapshot_with_envelope(&entity_value, envelope_ref))
            .flatten();
        let comment = (resource == ResourceKind::Comment)
            .then(|| extract_comment_event_snapshot(&entity_value))
            .flatten();
        let agent_session = (resource == ResourceKind::AgentSession)
            .then(|| {
                extract_agent_session_event_snapshot_with_envelope(&entity_value, envelope_ref)
            })
            .flatten();

        events.push(ExtractedEvent {
            event: NormalizedLinearEvent {
                dedupe_key,
                resource,
                action,
                entity_id,
                created_at,
                updated_at,
                has_server_timestamp,
                has_updated_at,
                observed_at,
                source: EventSource::Subscription,
                field_shape: json_field_shape(&shape_value),
                issue,
                comment,
                agent_session,
            },
            has_server_timestamp,
            secondary_dedupe_key,
        });
    }

    events
}

fn infer_resource_kind(explicit_type: Option<&str>, root_field: &str) -> ResourceKind {
    if let Some(kind) = explicit_type
        .map(classify_resource_name)
        .filter(|kind| *kind != ResourceKind::Unknown)
    {
        return kind;
    }
    classify_resource_name(root_field)
}

pub(super) fn classify_resource_name(raw: &str) -> ResourceKind {
    let candidate = raw.to_ascii_lowercase();
    if candidate.contains("agentactivity")
        || candidate.contains("agent_activity")
        || candidate.contains("agent-activity")
    {
        ResourceKind::AgentActivity
    } else if candidate.contains("agentsession")
        || candidate.contains("agent_session")
        || candidate.contains("agent-session")
    {
        ResourceKind::AgentSession
    } else if candidate.contains("comment") {
        ResourceKind::Comment
    } else if candidate.contains("project") {
        ResourceKind::Project
    } else if candidate.contains("issue") {
        ResourceKind::Issue
    } else {
        ResourceKind::Unknown
    }
}

fn normalize_action(raw: &str) -> String {
    let trimmed = raw.trim();
    if is_create_action(trimmed) {
        "create".to_string()
    } else {
        trimmed.to_string()
    }
}

fn infer_action(root_field: &str) -> &'static str {
    let lower = root_field.to_ascii_lowercase();
    if lower.ends_with("created") {
        "create"
    } else if lower.ends_with("prompted") {
        "prompted"
    } else if lower.ends_with("unarchived") {
        "unarchive"
    } else if lower.ends_with("archived") {
        "archive"
    } else if lower.ends_with("deleted") || lower.ends_with("removed") {
        "delete"
    } else {
        "update"
    }
}
