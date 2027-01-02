//! Public types, metrics, commands, and [`LinearSubscriptionClient`] handle.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::linear_subscriptions::{
    LinearSubscriptionConfig, LinearSyncError, NormalizedLinearEvent, ResourceWatermarks,
    SubscribePayload,
};

/// A GraphQL subscription operation to register after `connection_ack`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionOperation {
    pub id: String,
    pub payload: SubscribePayload,
}

impl SubscriptionOperation {
    pub fn new(id: impl Into<String>, query: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            payload: SubscribePayload::new(query),
        }
    }
}

/// Outcome of probing a single `agent*` GraphQL subscription field on `graphql-transport-ws`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentSubscriptionProbeResult {
    pub field_name: String,
    pub operation_id: String,
    pub accepted: bool,
    pub error: Option<String>,
}

/// External control signals for testing and graceful shutdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionCommand {
    /// Forces an abrupt disconnect to exercise reconnect, backoff, catch-up, and deduplication.
    SimulateDisconnect,
    /// Gracefully completes active subscriptions and exits the reconnect loop.
    Shutdown,
}

/// Metrics collected across a streaming session run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMetrics {
    pub connections_established: u32,
    pub reconnect_attempts: u32,
    pub keepalive_pings_sent: u64,
    pub keepalive_pongs_received: u64,
    pub server_pings_answered: u64,
    pub subscription_events_delivered: u64,
    pub catchup_events_delivered: u64,
    pub catchup_failures: u64,
    pub duplicates_suppressed: u64,
    #[serde(default)]
    pub suppressed_observer_dropped: u64,
    pub subscription_error_count: u64,
    pub subscription_errors: Vec<String>,
    /// High-water mark across resources when no catch-up floor is pending, or clamped to the
    /// oldest unrecovered floor (`safe_resume_watermark`) whenever catch-up remains incomplete.
    pub last_watermark: Option<DateTime<Utc>>,
    /// Conservative scalar resume checkpoint (`resource_watermarks.overall_min()`) guaranteed
    /// never to advance past any resource's watermark or unrecovered catch-up floor.
    pub safe_resume_watermark: Option<DateTime<Utc>>,
    pub resource_watermarks: ResourceWatermarks,
}

/// Result of probing an outbound WebSocket endpoint for `graphql-transport-ws` support.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebSocketProbeResult {
    pub ws_url: String,
    pub requested_subprotocol: String,
    pub upgrade_succeeded: bool,
    pub http_status: Option<u16>,
    pub negotiated_subprotocol: Option<String>,
    pub response_headers: BTreeMap<String, String>,
    pub connection_ack_received: bool,
    pub handshake_latency_ms: Option<u64>,
    pub keepalive_pong_received: bool,
    pub keepalive_rtt_ms: Option<u64>,
    pub subscribe_accepted: Option<bool>,
    pub subscribe_error: Option<String>,
    pub response_body_snippet: Option<String>,
    pub error: Option<String>,
}

/// Outbound `tokio-tungstenite` client speaking `graphql-transport-ws` with reconnect + catch-up.
#[derive(Debug, Clone)]
pub struct LinearSubscriptionClient {
    pub(super) config: LinearSubscriptionConfig,
    pub(super) suppressed_live_creation_observer: Option<mpsc::Sender<NormalizedLinearEvent>>,
}

impl LinearSubscriptionClient {
    pub fn new(config: LinearSubscriptionConfig) -> Result<Self, LinearSyncError> {
        config.validate()?;
        Ok(Self {
            config,
            suppressed_live_creation_observer: None,
        })
    }

    /// Registers an observer channel that receives live `AgentSession` creation events suppressed
    /// by cross-source deduplication (e.g., when HTTP catch-up delivers a newly created session
    /// before its matching live `agentSessionCreated` frame arrives). Events are forwarded via a
    /// bounded independent background task so notifications keep draining across reconnects without
    /// blocking primary delivery or keepalive pings; if the observer stalls and overflows the
    /// bounded forwarder queue, excess observer notifications are shed and counted in
    /// [`SessionMetrics::suppressed_observer_dropped`] without disconnecting primary subscriptions.
    pub fn with_suppressed_live_creation_observer(
        mut self,
        observer: mpsc::Sender<NormalizedLinearEvent>,
    ) -> Self {
        self.suppressed_live_creation_observer = Some(observer);
        self
    }

    pub fn config(&self) -> &LinearSubscriptionConfig {
        &self.config
    }
}
