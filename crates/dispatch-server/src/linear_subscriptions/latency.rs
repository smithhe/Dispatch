//! Agent session delivery and acknowledgement latency measurements.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::catchup::AgentActivityAckResult;
use super::events::{
    EventSource, NormalizedLinearEvent, ResourceKind, default_true, is_create_action,
    is_prompted_action,
};

/// Linear's documented responsiveness window for acknowledging a newly created `AgentSession`.
pub const LINEAR_AGENT_SESSION_SLA_MS: i64 = 10_000;
/// Target immediate acknowledgement latency for `AgentSession` thought responses.
pub const TARGET_IMMEDIATE_ACK_MS: i64 = 2_000;

/// Redacted latency and immediate-acknowledgement measurement for a single `AgentSession` /
/// `AgentActivity` event evaluated against Linear's 10-second responsiveness requirement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentSessionLatencyMeasurement {
    pub resource: ResourceKind,
    pub action: String,
    pub source: EventSource,
    pub event_timestamp: DateTime<Utc>,
    #[serde(default = "default_true")]
    pub has_authoritative_timestamp: bool,
    pub observed_at: DateTime<Utc>,
    pub delivery_latency_ms: i64,
    #[serde(default)]
    pub delivery_clock_skew_negative: bool,
    pub within_10s_sla: bool,
    pub ack_attempted: bool,
    pub ack_succeeded: Option<bool>,
    pub ack_rpc_latency_ms: Option<u64>,
    pub end_to_end_ack_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_end_to_end_ack_ms: Option<i64>,
    #[serde(default)]
    pub ack_latency_server_anchored: bool,
    #[serde(default)]
    pub ack_clock_skew_negative: bool,
    pub ack_within_2s_target: Option<bool>,
    pub ack_within_10s_sla: Option<bool>,
    pub ack_error: Option<String>,
    pub field_shape: Vec<String>,
}

impl AgentSessionLatencyMeasurement {
    pub fn from_event(event: &NormalizedLinearEvent) -> Self {
        let is_creation = is_create_action(&event.action);
        let (event_timestamp, has_authoritative_timestamp) = if is_creation {
            match event.created_at {
                Some(created_at) => (created_at, true),
                None => (event.updated_at, false),
            }
        } else {
            (
                event.updated_at,
                event.has_server_timestamp && event.has_updated_at,
            )
        };
        let delivery_latency_ms = (event.observed_at - event_timestamp).num_milliseconds();
        let delivery_clock_skew_negative = delivery_latency_ms < 0;
        Self {
            resource: event.resource,
            action: event.action.clone(),
            source: event.source,
            event_timestamp,
            has_authoritative_timestamp,
            observed_at: event.observed_at,
            delivery_latency_ms,
            delivery_clock_skew_negative,
            within_10s_sla: has_authoritative_timestamp
                && !delivery_clock_skew_negative
                && delivery_latency_ms <= LINEAR_AGENT_SESSION_SLA_MS,
            ack_attempted: false,
            ack_succeeded: None,
            ack_rpc_latency_ms: None,
            end_to_end_ack_ms: None,
            local_end_to_end_ack_ms: None,
            ack_latency_server_anchored: false,
            ack_clock_skew_negative: false,
            ack_within_2s_target: None,
            ack_within_10s_sla: None,
            ack_error: None,
            field_shape: event.field_shape.clone(),
        }
    }

    pub fn is_live_agent_session_creation(&self) -> bool {
        self.resource == ResourceKind::AgentSession
            && self.source == EventSource::Subscription
            && is_create_action(&self.action)
    }

    pub fn is_live_agent_session_prompted(&self) -> bool {
        self.resource == ResourceKind::AgentSession
            && self.source == EventSource::Subscription
            && is_prompted_action(&self.action)
    }

    pub fn record_ack_success(&mut self, ack: &AgentActivityAckResult) {
        let local_end_to_end_ack_ms = (ack.completed_at - self.event_timestamp).num_milliseconds();
        let server_end_to_end_ack_ms = ack
            .created_at
            .map(|ack_created| (ack_created - self.event_timestamp).num_milliseconds());
        let end_to_end_ack_ms = server_end_to_end_ack_ms.unwrap_or(local_end_to_end_ack_ms);
        let ack_latency_server_anchored = server_end_to_end_ack_ms.is_some();
        let ack_clock_skew_negative = end_to_end_ack_ms < 0 || local_end_to_end_ack_ms < 0;
        let sla_delta_valid = self.has_authoritative_timestamp && end_to_end_ack_ms >= 0;

        self.ack_attempted = true;
        self.ack_succeeded = Some(ack.success);
        self.ack_rpc_latency_ms = Some(ack.rpc_latency_ms);
        self.end_to_end_ack_ms = Some(end_to_end_ack_ms);
        self.local_end_to_end_ack_ms = Some(local_end_to_end_ack_ms);
        self.ack_latency_server_anchored = ack_latency_server_anchored;
        self.ack_clock_skew_negative = ack_clock_skew_negative;
        self.ack_within_2s_target =
            Some(ack.success && sla_delta_valid && end_to_end_ack_ms <= TARGET_IMMEDIATE_ACK_MS);
        self.ack_within_10s_sla = Some(
            ack.success && sla_delta_valid && end_to_end_ack_ms <= LINEAR_AGENT_SESSION_SLA_MS,
        );
        self.ack_error = if ack.success {
            None
        } else {
            Some("agentActivityCreate returned success=false".to_string())
        };
    }

    pub fn record_ack_failure(&mut self, error: String) {
        self.ack_attempted = true;
        self.ack_succeeded = Some(false);
        self.ack_within_2s_target = Some(false);
        self.ack_within_10s_sla = Some(false);
        self.ack_error = Some(error);
    }
}
