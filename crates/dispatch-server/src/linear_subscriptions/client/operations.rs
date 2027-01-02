//! Default Linear GraphQL subscription operations and schema-aware agent probe builders.

use crate::linear_subscriptions::AgentSessionSchemaReport;

use super::types::SubscriptionOperation;

/// Core Linear GraphQL subscription operations covering issues, comments, and projects,
/// paired with their exact root GraphQL subscription field names.
const DEFAULT_LINEAR_SUBSCRIPTION_SPECS: &[(&str, &str, &str)] = &[
    (
        "issueCreated",
        "issue-created",
        "subscription DispatchIssueCreated { issueCreated { id createdAt updatedAt description state { id name type } assignee { id } delegate { id } project { id } team { id } } }",
    ),
    (
        "issueUpdated",
        "issue-updated",
        "subscription DispatchIssueUpdated { issueUpdated { id createdAt updatedAt description state { id name type } assignee { id } delegate { id } project { id } team { id } } }",
    ),
    (
        "commentCreated",
        "comment-created",
        "subscription DispatchCommentCreated { commentCreated { id createdAt updatedAt body user { id } issue { id assignee { id } delegate { id } } } }",
    ),
    (
        "commentUpdated",
        "comment-updated",
        "subscription DispatchCommentUpdated { commentUpdated { id createdAt updatedAt body user { id } issue { id assignee { id } delegate { id } } } }",
    ),
    (
        "projectCreated",
        "project-created",
        "subscription DispatchProjectCreated { projectCreated { id createdAt updatedAt status { id name type } } }",
    ),
    (
        "projectUpdated",
        "project-updated",
        "subscription DispatchProjectUpdated { projectUpdated { id createdAt updatedAt status { id name type } } }",
    ),
];

/// Core Linear GraphQL subscription operations covering issues, comments, and projects.
pub fn default_linear_subscriptions() -> Vec<SubscriptionOperation> {
    DEFAULT_LINEAR_SUBSCRIPTION_SPECS
        .iter()
        .map(|(_root_field, id, query)| SubscriptionOperation::new(*id, *query))
        .collect()
}

/// Returns the default subscription operation whose root GraphQL subscription field matches
/// `root_field_name` exactly (avoiding substring collisions against nested selection fields).
pub fn default_linear_subscription_for_field(
    root_field_name: &str,
) -> Option<SubscriptionOperation> {
    DEFAULT_LINEAR_SUBSCRIPTION_SPECS
        .iter()
        .find(|(root_field, _, _)| *root_field == root_field_name)
        .map(|(_, id, query)| SubscriptionOperation::new(*id, *query))
}

/// Default Linear GraphQL subscription operations for `AgentSession` and `AgentActivity` events
/// matching Linear's live `Subscription` root fields.
const DEFAULT_AGENT_SESSION_SUBSCRIPTION_SPECS: &[(&str, &str, &str)] = &[
    (
        "agentSessionCreated",
        "agent-session-created",
        "subscription DispatchAgentSessionCreated { agentSessionCreated { id createdAt updatedAt status appUser { id } comment { body } issue { id assignee { id } delegate { id } } } }",
    ),
    (
        "agentSessionUpdated",
        "agent-session-updated",
        "subscription DispatchAgentSessionUpdated { agentSessionUpdated { id createdAt updatedAt status appUser { id } comment { body } issue { id assignee { id } delegate { id } } } }",
    ),
    (
        "agentActivityCreated",
        "agent-activity-created",
        "subscription DispatchAgentActivityCreated { agentActivityCreated { id createdAt ephemeral agentSession { id } } }",
    ),
];

/// Stable operation IDs for known `agent*` root subscription fields (including optional
/// `agentSessionPrompted` if exposed by a server schema).
const KNOWN_AGENT_SUBSCRIPTION_IDS: &[(&str, &str)] = &[
    ("agentSessionCreated", "agent-session-created"),
    ("agentSessionUpdated", "agent-session-updated"),
    ("agentSessionPrompted", "agent-session-prompted"),
    ("agentActivityCreated", "agent-activity-created"),
];

/// Default GraphQL subscription operations covering `AgentSession` and `AgentActivity` streams.
pub fn default_agent_session_subscriptions() -> Vec<SubscriptionOperation> {
    DEFAULT_AGENT_SESSION_SUBSCRIPTION_SPECS
        .iter()
        .map(|(_root_field, id, query)| SubscriptionOperation::new(*id, *query))
        .collect()
}

/// Returns the default `AgentSession` / `AgentActivity` subscription operation matching
/// `root_field_name` exactly (including `agentSessionPrompted` when advertised by a server schema).
pub fn default_agent_session_subscription_for_field(
    root_field_name: &str,
) -> Option<SubscriptionOperation> {
    if root_field_name == "agentSessionPrompted" {
        return Some(SubscriptionOperation::new(
            "agent-session-prompted",
            "subscription DispatchAgentSessionPrompted { agentSessionPrompted { id createdAt updatedAt status appUser { id } comment { body } issue { id assignee { id } delegate { id } } } }",
        ));
    }
    DEFAULT_AGENT_SESSION_SUBSCRIPTION_SPECS
        .iter()
        .find(|(root_field, _, _)| *root_field == root_field_name)
        .map(|(_, id, query)| SubscriptionOperation::new(*id, *query))
}

fn unwrap_graphql_type_name(raw: &str) -> &str {
    raw.trim_matches(|c| c == '!' || c == '[' || c == ']')
}

fn validated_field_selection(
    preferred_scalars: &[&str],
    preferred_objects: &[(&str, &str)],
    available: &[String],
) -> String {
    let mut selected: Vec<String> = preferred_scalars
        .iter()
        .copied()
        .filter(|field| available.iter().any(|candidate| candidate == field))
        .map(str::to_string)
        .collect();
    for (obj_field, sub_selection) in preferred_objects {
        if available.iter().any(|candidate| candidate == obj_field) {
            selected.push(format!("{obj_field} {{ {sub_selection} }}"));
        }
    }
    if selected.is_empty() {
        "id".to_string()
    } else {
        selected.join(" ")
    }
}

/// Shared schema-aware builder for both `probe` and `watch` `AgentSession` / `AgentActivity`
/// subscription operations. Validates scalar and nested object selections against the
/// introspected object fields and falls back to `{ id }` for envelope or unknown return types.
pub fn build_agent_subscription_probe_operations(
    agent_schema: &AgentSessionSchemaReport,
) -> Vec<(String, SubscriptionOperation)> {
    agent_schema
        .agent_subscription_fields
        .iter()
        .enumerate()
        .map(|(idx, field)| {
            let op_id = KNOWN_AGENT_SUBSCRIPTION_IDS
                .iter()
                .find(|(root_field, _)| *root_field == field.name)
                .map(|(_, id)| (*id).to_string())
                .unwrap_or_else(|| format!("agent-probe-{idx}"));

            let selection = match unwrap_graphql_type_name(&field.return_type) {
                "AgentSession" if !agent_schema.agent_session_type_fields.is_empty() => {
                    validated_field_selection(
                        &[
                            "id",
                            "createdAt",
                            "updatedAt",
                            "status",
                            "promptContext",
                            "prompt",
                            "appUserId",
                            "actorId",
                        ],
                        &[
                            ("appUser", "id"),
                            ("actor", "id"),
                            ("comment", "body"),
                            ("issue", "id assignee { id } delegate { id }"),
                        ],
                        &agent_schema.agent_session_type_fields,
                    )
                }
                "AgentActivity" if !agent_schema.agent_activity_type_fields.is_empty() => {
                    validated_field_selection(
                        &["id", "createdAt", "ephemeral", "updatedAt"],
                        &[("agentSession", "id")],
                        &agent_schema.agent_activity_type_fields,
                    )
                }
                _ => "id".to_string(),
            };

            let op = SubscriptionOperation::new(
                op_id,
                format!(
                    "subscription DispatchAgentProbe{idx} {{ {} {{ {selection} }} }}",
                    field.name
                ),
            );
            (field.name.clone(), op)
        })
        .collect()
}
