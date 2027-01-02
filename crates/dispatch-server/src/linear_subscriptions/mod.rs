//! Linear private outbound GraphQL subscription spike (`graphql-transport-ws` + `reqwest`).
//!
//! Designed for zero inbound ports and zero public webhook endpoints:
//! - Outbound WebSocket connection implementing `graphql-transport-ws` handshake and keepalive.
//! - Bounded exponential backoff with jitter and clean resubscription.
//! - Bounded duplicate-event suppression and watermark-based HTTP GraphQL gap recovery.
//! - Secret-safe configuration, error formatting, and diagnostic redaction.

pub mod backoff;
pub mod catchup;
pub mod client;
pub mod dedupe;
pub mod protocol;

mod auth;
mod config;
mod diagnostics;
mod error;
mod events;
mod extraction;
mod gates;
mod latency;
mod watermarks;

#[cfg(test)]
mod tests;

pub use auth::{LinearAuth, SecretString};
pub use backoff::{BackoffPolicy, BackoffState};
pub use catchup::{
    AgentActivityAckResult, AgentSessionSchemaReport, CatchUpBatchOutcome, CatchUpProbeResult,
    IntrospectedField, LinearHttpClient, SchemaIntrospectionReport,
};
pub use client::{
    AgentSubscriptionProbeResult, LinearSubscriptionClient, SessionCommand, SessionMetrics,
    SubscriptionOperation, WebSocketProbeResult, build_agent_subscription_probe_operations,
    default_agent_session_subscription_for_field, default_agent_session_subscriptions,
    default_linear_subscription_for_field, default_linear_subscriptions,
};
pub use config::{
    DEFAULT_CATCHUP_MAX_PAGES_PER_RESOURCE, DEFAULT_CATCHUP_OVERLAP, DEFAULT_LINEAR_HTTP_URL,
    DEFAULT_LINEAR_WS_URL, DEFAULT_MAX_HTTP_RESPONSE_BYTES, DEFAULT_MAX_WS_MESSAGE_BYTES,
    LinearSubscriptionConfig,
};
pub(crate) use config::{validate_endpoint_url, validate_positive_duration};
pub use dedupe::DedupeCache;
pub use diagnostics::{build_safe_env_filter, json_field_shape, redact_secret_occurrences};
pub use error::LinearSyncError;
pub use events::{
    EventSource, LinearAgentSessionEventSnapshot, LinearCommentEventSnapshot,
    LinearIssueEventSnapshot, NormalizedLinearEvent, RedactedEventSummary, ResourceKind,
    is_create_action, is_prompted_action,
};
pub(crate) use extraction::{
    extract_agent_session_event_snapshot, extract_agent_session_event_snapshot_with_envelope,
    extract_comment_event_snapshot, extract_issue_event_snapshot,
    extract_issue_event_snapshot_with_envelope,
};
pub use gates::{LiveProbeReport, evaluate_agent_session_gate, evaluate_private_subscription_gate};
pub use latency::{
    AgentSessionLatencyMeasurement, LINEAR_AGENT_SESSION_SLA_MS, TARGET_IMMEDIATE_ACK_MS,
};
pub use protocol::{
    ClientMessage, GRAPHQL_TRANSPORT_WS_PROTOCOL, ProtocolError, ServerMessage, SubscribePayload,
};
pub use watermarks::{ResourceWatermarks, WatermarkTracker};
