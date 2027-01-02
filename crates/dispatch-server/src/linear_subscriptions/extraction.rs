//! Extraction of typed snapshots from Linear JSON nodes and event envelopes.

use serde_json::Value;

use super::events::{
    LinearAgentSessionEventSnapshot, LinearCommentEventSnapshot, LinearIssueEventSnapshot,
};

/// Extracts typed workflow-relevant fields from a Linear `Issue` JSON node and optional envelope.
pub(crate) fn extract_issue_event_snapshot_with_envelope(
    node: &Value,
    envelope: Option<&Value>,
) -> Option<LinearIssueEventSnapshot> {
    let obj = node.as_object()?;
    let state = obj.get("state").and_then(Value::as_object);
    let non_empty = |value: Option<&Value>| -> Option<String> {
        value
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let nested_id =
        |key: &str| -> Option<String> { non_empty(obj.get(key).and_then(|v| v.get("id"))) };
    let updated_from = envelope
        .and_then(|env| env.get("updatedFrom"))
        .or_else(|| obj.get("updatedFrom"))
        .and_then(Value::as_object);

    Some(LinearIssueEventSnapshot {
        team_id: nested_id("team").or_else(|| non_empty(obj.get("teamId"))),
        project_id: nested_id("project").or_else(|| non_empty(obj.get("projectId"))),
        state_id: state
            .and_then(|s| non_empty(s.get("id")))
            .or_else(|| non_empty(obj.get("stateId"))),
        state_name: state.and_then(|s| non_empty(s.get("name"))),
        state_type: state.and_then(|s| non_empty(s.get("type"))),
        assignee_id: nested_id("assignee").or_else(|| non_empty(obj.get("assigneeId"))),
        has_assignee_field: obj.contains_key("assignee") || obj.contains_key("assigneeId"),
        delegate_id: nested_id("delegate").or_else(|| non_empty(obj.get("delegateId"))),
        has_delegate_field: obj.contains_key("delegate") || obj.contains_key("delegateId"),
        title: non_empty(obj.get("title")),
        description: obj
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_string),
        has_description_field: obj.contains_key("description"),
        has_updated_from: updated_from.is_some(),
        updated_from_delegate: updated_from
            .is_some_and(|u| u.contains_key("delegate") || u.contains_key("delegateId")),
        updated_from_description: updated_from.is_some_and(|u| u.contains_key("description")),
    })
}

/// Extracts typed workflow-relevant fields from a Linear `Issue` JSON node.
pub(crate) fn extract_issue_event_snapshot(node: &Value) -> Option<LinearIssueEventSnapshot> {
    extract_issue_event_snapshot_with_envelope(node, None)
}

/// Extracts typed routing-relevant fields from a Linear `Comment` JSON node.
pub(crate) fn extract_comment_event_snapshot(node: &Value) -> Option<LinearCommentEventSnapshot> {
    let obj = node.as_object()?;
    let non_empty = |value: Option<&Value>| -> Option<String> {
        value
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let issue_obj = obj.get("issue").and_then(Value::as_object);
    let issue_nested_id = |key: &str| -> Option<String> {
        issue_obj.and_then(|issue| {
            non_empty(issue.get(key).and_then(|v| v.get("id")))
                .or_else(|| non_empty(issue.get(&format!("{key}Id"))))
        })
    };

    Some(LinearCommentEventSnapshot {
        issue_id: issue_obj
            .and_then(|issue| non_empty(issue.get("id")))
            .or_else(|| non_empty(obj.get("issueId"))),
        body: obj.get("body").and_then(Value::as_str).map(str::to_string),
        author_id: non_empty(obj.get("user").and_then(|v| v.get("id")))
            .or_else(|| non_empty(obj.get("userId")))
            .or_else(|| non_empty(obj.get("actor").and_then(|v| v.get("id"))))
            .or_else(|| non_empty(obj.get("actorId"))),
        issue_assignee_id: issue_nested_id("assignee")
            .or_else(|| non_empty(obj.get("assignee").and_then(|v| v.get("id"))))
            .or_else(|| non_empty(obj.get("assigneeId"))),
        issue_delegate_id: issue_nested_id("delegate")
            .or_else(|| non_empty(obj.get("delegate").and_then(|v| v.get("id"))))
            .or_else(|| non_empty(obj.get("delegateId"))),
    })
}

/// Extracts typed routing and prompt fields from a Linear `AgentSession` JSON node and optional
/// outer event envelope (preserving envelope-level `promptContext`, `agentActivity`, `appUser`,
/// and `actor` fields when wrapped in `{ action, type, data: { ... } }`).
pub(crate) fn extract_agent_session_event_snapshot_with_envelope(
    node: &Value,
    envelope: Option<&Value>,
) -> Option<LinearAgentSessionEventSnapshot> {
    let obj = node.as_object()?;
    let env_obj = envelope.and_then(Value::as_object);
    let non_empty = |value: Option<&Value>| -> Option<String> {
        value
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let issue_obj = obj
        .get("issue")
        .and_then(Value::as_object)
        .or_else(|| env_obj.and_then(|env| env.get("issue").and_then(Value::as_object)));
    let issue_nested_id = |key: &str| -> Option<String> {
        issue_obj.and_then(|issue| {
            non_empty(issue.get(key).and_then(|v| v.get("id")))
                .or_else(|| non_empty(issue.get(&format!("{key}Id"))))
        })
    };
    let is_non_prompt_activity = |val: &Value| -> bool {
        non_empty(val.pointer("/agentActivity/content/type"))
            .is_some_and(|kind| !kind.eq_ignore_ascii_case("prompt"))
    };
    let extract_direct_prompt = |val: &Value| -> Option<String> {
        let map = val.as_object()?;
        non_empty(val.pointer("/agentActivity/content/body"))
            .or_else(|| non_empty(map.get("prompt")))
            .or_else(|| non_empty(map.get("promptContext")))
            .or_else(|| non_empty(map.get("body")))
    };
    let extract_comment_prompt =
        |val: &Value| -> Option<String> { non_empty(val.pointer("/comment/body")) };
    // Enforce envelope-over-entity precedence while short-circuiting non-`prompt` agent activities
    // (`thought`, `response`, `action`, `error`, `elicitation`) to `None` so they cannot fall back
    // to the session's initial persisted `/comment/body`:
    // 1. If the outer envelope carries a non-`prompt` activity, short-circuit to `None`.
    // 2. Otherwise, if the outer envelope carries an explicit direct prompt, use it even if `node`
    //    holds a stale non-`prompt` activity.
    // 3. Otherwise, if `node` carries a non-`prompt` activity, short-circuit to `None`.
    // 4. Otherwise, fall back to `node` direct fields, then envelope/node `/comment/body`.
    let prompt_body = if envelope.is_some_and(is_non_prompt_activity) {
        None
    } else if let Some(envelope_prompt) = envelope.and_then(extract_direct_prompt) {
        Some(envelope_prompt)
    } else if is_non_prompt_activity(node) {
        None
    } else {
        extract_direct_prompt(node)
            .or_else(|| envelope.and_then(extract_comment_prompt))
            .or_else(|| extract_comment_prompt(node))
    };

    Some(LinearAgentSessionEventSnapshot {
        issue_id: issue_obj
            .and_then(|issue| non_empty(issue.get("id")))
            .or_else(|| non_empty(obj.get("issueId")))
            .or_else(|| env_obj.and_then(|env| non_empty(env.get("issueId")))),
        app_user_id: non_empty(obj.get("appUser").and_then(|v| v.get("id")))
            .or_else(|| non_empty(obj.get("appUserId")))
            .or_else(|| {
                env_obj.and_then(|env| non_empty(env.get("appUser").and_then(|v| v.get("id"))))
            })
            .or_else(|| env_obj.and_then(|env| non_empty(env.get("appUserId")))),
        actor_id: non_empty(obj.get("actor").and_then(|v| v.get("id")))
            .or_else(|| non_empty(obj.get("actorId")))
            .or_else(|| {
                env_obj.and_then(|env| non_empty(env.get("actor").and_then(|v| v.get("id"))))
            })
            .or_else(|| env_obj.and_then(|env| non_empty(env.get("actorId")))),
        status: non_empty(obj.get("status"))
            .or_else(|| env_obj.and_then(|env| non_empty(env.get("status")))),
        prompt_body,
        assignee_id: issue_nested_id("assignee")
            .or_else(|| non_empty(obj.get("assignee").and_then(|v| v.get("id"))))
            .or_else(|| non_empty(obj.get("assigneeId")))
            .or_else(|| env_obj.and_then(|env| non_empty(env.get("assigneeId")))),
        delegate_id: issue_nested_id("delegate")
            .or_else(|| non_empty(obj.get("delegate").and_then(|v| v.get("id"))))
            .or_else(|| non_empty(obj.get("delegateId")))
            .or_else(|| env_obj.and_then(|env| non_empty(env.get("delegateId")))),
    })
}

/// Extracts typed routing and prompt fields from a Linear `AgentSession` JSON node.
pub(crate) fn extract_agent_session_event_snapshot(
    node: &Value,
) -> Option<LinearAgentSessionEventSnapshot> {
    extract_agent_session_event_snapshot_with_envelope(node, None)
}
