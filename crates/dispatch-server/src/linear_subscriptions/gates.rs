//! Subscription capability checks and the combined live probe report.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::catchup::{AgentSessionSchemaReport, CatchUpProbeResult, SchemaIntrospectionReport};
use super::client::{AgentSubscriptionProbeResult, WebSocketProbeResult};
use super::protocol::GRAPHQL_TRANSPORT_WS_PROTOCOL;

/// Evaluates whether the combined schema, WebSocket, and HTTP catch-up probes satisfy the
/// private outbound GraphQL subscription capability gate.
pub fn evaluate_private_subscription_gate(
    schema: &SchemaIntrospectionReport,
    websocket: &WebSocketProbeResult,
    catchup: &CatchUpProbeResult,
) -> (bool, Option<String>) {
    let mut gaps = Vec::new();
    if !schema.viewer_authenticated {
        gaps.push("Configured Linear credential failed viewer authentication".to_string());
    }
    let schema_has_subscriptions =
        schema.subscription_type_name.is_some() && !schema.subscription_fields.is_empty();
    if !schema_has_subscriptions {
        gaps.push(
            "GraphQL schema exposes no root subscriptionType / subscription fields".to_string(),
        );
    }
    if !websocket.upgrade_succeeded || !websocket.connection_ack_received {
        let detail = websocket
            .error
            .clone()
            .unwrap_or_else(|| "WebSocket handshake did not complete".to_string());
        gaps.push(format!(
            "Outbound graphql-transport-ws connection failed: {detail}"
        ));
    } else {
        if websocket.negotiated_subprotocol.as_deref() != Some(GRAPHQL_TRANSPORT_WS_PROTOCOL) {
            gaps.push(format!(
                "WebSocket negotiated subprotocol {:?} does not match expected `{GRAPHQL_TRANSPORT_WS_PROTOCOL}`",
                websocket.negotiated_subprotocol
            ));
        }
        if !websocket.keepalive_pong_received {
            let detail = websocket
                .error
                .clone()
                .unwrap_or_else(|| "no pong received".to_string());
            gaps.push(format!(
                "WebSocket keepalive ping/pong verification failed: {detail}"
            ));
        }
        if websocket.subscribe_accepted == Some(false) {
            let detail = websocket
                .subscribe_error
                .clone()
                .unwrap_or_else(|| "subscription operation rejected by server".to_string());
            gaps.push(format!(
                "Representative GraphQL subscribe operation rejected: {detail}"
            ));
        } else if schema_has_subscriptions && websocket.subscribe_accepted != Some(true) {
            gaps.push("Representative GraphQL subscribe operation was not verified".to_string());
        }
    }
    if !catchup.succeeded {
        let detail = catchup
            .error
            .clone()
            .unwrap_or_else(|| "unknown catch-up error".to_string());
        gaps.push(format!("HTTP GraphQL catch-up query failed: {detail}"));
    }

    let passes = gaps.is_empty();
    let summary = if gaps.is_empty() {
        None
    } else {
        Some(gaps.join("; "))
    };
    (passes, summary)
}

/// Evaluates whether the schema, OAuth WebSocket probe, `agentSession*` subscription probes,
/// and optional `AgentSession` catch-up probe satisfy the outbound `AgentSession` GraphQL
/// subscription capability gate.
pub fn evaluate_agent_session_gate(
    schema: &SchemaIntrospectionReport,
    agent_schema: &AgentSessionSchemaReport,
    websocket: &WebSocketProbeResult,
    agent_probes: &[AgentSubscriptionProbeResult],
    agent_session_catchup: Option<&CatchUpProbeResult>,
) -> (bool, Option<String>) {
    let mut gaps = Vec::new();
    if !schema.viewer_authenticated {
        gaps.push("OAuth credential failed viewer authentication".to_string());
    }
    if agent_schema.viewer_is_app != Some(true) {
        gaps.push(format!(
            "Authenticated Linear viewer is not confirmed as an `actor=app` OAuth application (`viewer.app` = {:?})",
            agent_schema.viewer_is_app
        ));
    }
    if !agent_schema.graphql_errors.is_empty() {
        gaps.push(format!(
            "AgentSession schema introspection returned GraphQL errors: {}",
            agent_schema.graphql_errors.join("; ")
        ));
    }
    if !websocket.upgrade_succeeded || !websocket.connection_ack_received {
        let detail = websocket
            .error
            .clone()
            .unwrap_or_else(|| "WebSocket handshake did not complete".to_string());
        gaps.push(format!(
            "Outbound graphql-transport-ws connection failed under OAuth auth: {detail}"
        ));
    } else {
        if websocket.negotiated_subprotocol.as_deref() != Some(GRAPHQL_TRANSPORT_WS_PROTOCOL) {
            gaps.push(format!(
                "WebSocket negotiated subprotocol {:?} does not match expected `{GRAPHQL_TRANSPORT_WS_PROTOCOL}`",
                websocket.negotiated_subprotocol
            ));
        }
        if !websocket.keepalive_pong_received {
            let detail = websocket
                .error
                .clone()
                .unwrap_or_else(|| "no pong received".to_string());
            gaps.push(format!(
                "WebSocket keepalive ping/pong verification failed: {detail}"
            ));
        }
    }

    let has_agent_session_created = agent_schema
        .agent_subscription_fields
        .iter()
        .any(|f| f.name == "agentSessionCreated");
    if !has_agent_session_created {
        gaps.push(
            "GraphQL root subscriptionType does not expose `agentSessionCreated`".to_string(),
        );
    } else {
        match agent_probes
            .iter()
            .find(|p| p.field_name == "agentSessionCreated")
        {
            None => {
                gaps.push("`agentSessionCreated` subscription operation was not probed".to_string())
            }
            Some(probe) if !probe.accepted => {
                let reason = probe
                    .error
                    .as_deref()
                    .unwrap_or("subscription rejected by server");
                gaps.push(format!(
                    "`agentSessionCreated` GraphQL subscription was rejected: {reason}"
                ));
            }
            Some(_) => {}
        }
    }

    // Verify follow-up `prompted` coverage: require `agentSessionPrompted` if exposed by the
    // schema, or fall back to confirming `agentSessionUpdated` is exposed and accepted.
    let has_agent_session_prompted = agent_schema
        .agent_subscription_fields
        .iter()
        .any(|f| f.name == "agentSessionPrompted");
    let has_agent_session_updated = agent_schema
        .agent_subscription_fields
        .iter()
        .any(|f| f.name == "agentSessionUpdated");
    if has_agent_session_prompted {
        match agent_probes
            .iter()
            .find(|p| p.field_name == "agentSessionPrompted")
        {
            None => gaps
                .push("`agentSessionPrompted` subscription operation was not probed".to_string()),
            Some(probe) if !probe.accepted => {
                let reason = probe
                    .error
                    .as_deref()
                    .unwrap_or("subscription rejected by server");
                gaps.push(format!(
                    "`agentSessionPrompted` GraphQL subscription was rejected: {reason}"
                ));
            }
            Some(_) => {}
        }
    } else if has_agent_session_updated {
        match agent_probes
            .iter()
            .find(|p| p.field_name == "agentSessionUpdated")
        {
            None => gaps.push(
                "`agentSessionUpdated` follow-up subscription operation was not probed".to_string(),
            ),
            Some(probe) if !probe.accepted => {
                let reason = probe
                    .error
                    .as_deref()
                    .unwrap_or("subscription rejected by server");
                gaps.push(format!(
                    "`agentSessionUpdated` follow-up GraphQL subscription was rejected: {reason}"
                ));
            }
            Some(_) => {}
        }
    } else {
        gaps.push(
            "GraphQL root subscriptionType exposes neither `agentSessionPrompted` nor `agentSessionUpdated` for follow-up events".to_string(),
        );
    }

    if let Some(catchup) = agent_session_catchup
        && !catchup.succeeded
    {
        let detail = catchup
            .error
            .clone()
            .unwrap_or_else(|| "unknown catch-up error".to_string());
        gaps.push(format!("AgentSession HTTP catch-up probe failed: {detail}"));
    }

    let passes = gaps.is_empty();
    let summary = if gaps.is_empty() {
        None
    } else {
        Some(gaps.join("; "))
    };
    (passes, summary)
}

/// Combined redacted evidence report from running the live capability probe against Linear.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveProbeReport {
    pub probed_at: DateTime<Utc>,
    #[serde(default)]
    pub auth_mode: String,
    pub http_url: String,
    pub ws_url: String,
    pub schema: SchemaIntrospectionReport,
    pub websocket: WebSocketProbeResult,
    pub catchup: CatchUpProbeResult,
    pub passes_private_subscription_gate: bool,
    pub gap_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session_schema: Option<AgentSessionSchemaReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session_catchup: Option<CatchUpProbeResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agent_subscription_probes: Vec<AgentSubscriptionProbeResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session_prompted_probe_accepted: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passes_agent_session_gate: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session_gap_summary: Option<String>,
}
