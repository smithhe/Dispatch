use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures_util::future::BoxFuture;
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderName, HeaderValue, SEC_WEBSOCKET_PROTOCOL};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time::{MissedTickBehavior, Sleep, interval, sleep, timeout};
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::error::ProtocolError as WsProtocolError;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};

use super::catchup::{ResourceInstants, parse_http_date_header};
use super::{
    AgentSessionSchemaReport, BackoffState, CatchUpBatchOutcome, ClientMessage, DedupeCache,
    EventSource, GRAPHQL_TRANSPORT_WS_PROTOCOL, LinearHttpClient, LinearSubscriptionConfig,
    LinearSyncError, NormalizedLinearEvent, ResourceKind, ResourceWatermarks, ServerMessage,
    SubscribePayload, extract_agent_session_event_snapshot_with_envelope,
    extract_comment_event_snapshot, extract_issue_event_snapshot_with_envelope, is_create_action,
    is_prompted_action, json_field_shape, redact_secret_occurrences,
};

const MAX_RETAINED_SUBSCRIPTION_ERRORS: usize = 50;
const MAX_SUBSCRIPTION_ERROR_CHARS: usize = 512;
const MAX_IN_SESSION_RESUBSCRIBES: u32 = 1;
const MAX_PENDING_LIVE_DELIVERY: usize = 1_024;
const SUBSCRIBE_PROBE_CORRELATED_GRACE: Duration = Duration::from_millis(150);
const SUBSCRIBE_PROBE_UNCORRELATED_WINDOW: Duration = Duration::from_millis(500);
const CLOCK_SKEW_SAFETY_MARGIN: Duration = Duration::from_secs(60);
const UPGRADE_DATE_CALIBRATION_TOLERANCE: Duration = Duration::from_secs(1);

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

type CatchUpFuture = BoxFuture<
    'static,
    (
        u64,
        Instant,
        ResourceWatermarks,
        Result<CatchUpBatchOutcome, LinearSyncError>,
    ),
>;

struct InFlightCatchUpBatch {
    remaining: usize,
    generation: u64,
    started_instant: Instant,
    succeeded_floor: ResourceWatermarks,
    resource_server_times: ResourceWatermarks,
    resource_server_instants: ResourceInstants,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FloorSource {
    /// Authoritative timestamp calibrated against the GraphQL HTTP catch-up endpoint's `Date`
    /// header (adjusted for request duration + 1s HTTP `Date` truncation).
    CatchUpServerDate,
    /// Uncalibrated timestamp from the WebSocket upgrade response's `Date` header (which may come
    /// from an edge/proxy clock differing from the GraphQL API server clock).
    UpgradeDate,
    /// Uncalibrated local-clock fallback (`Utc::now() - CLOCK_SKEW_SAFETY_MARGIN`).
    LocalFallback,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct UnseenFloor {
    ts: DateTime<Utc>,
    source: FloorSource,
    /// Monotonic local instant when this floor boundary was captured, used to project a GraphQL
    /// catch-up `server_ts` back to the pre-outage/pre-subscribe boundary via `server_ts - elapsed`.
    captured_at: Instant,
}

#[derive(Debug, Clone, Default)]
struct UnseenResourceFloors {
    issues: Option<UnseenFloor>,
    comments: Option<UnseenFloor>,
    projects: Option<UnseenFloor>,
    agent_sessions: Option<UnseenFloor>,
}

impl UnseenResourceFloors {
    const fn get(&self, resource: ResourceKind) -> Option<UnseenFloor> {
        match resource {
            ResourceKind::Issue => self.issues,
            ResourceKind::Comment => self.comments,
            ResourceKind::Project => self.projects,
            ResourceKind::AgentSession => self.agent_sessions,
            ResourceKind::AgentActivity | ResourceKind::Unknown => None,
        }
    }

    fn set(&mut self, resource: ResourceKind, value: Option<UnseenFloor>) {
        match resource {
            ResourceKind::Issue => self.issues = value,
            ResourceKind::Comment => self.comments = value,
            ResourceKind::Project => self.projects = value,
            ResourceKind::AgentSession => self.agent_sessions = value,
            ResourceKind::AgentActivity | ResourceKind::Unknown => {}
        }
    }
}

const CORE_CATCHUP_RESOURCES: &[ResourceKind] = &[
    ResourceKind::Issue,
    ResourceKind::Comment,
    ResourceKind::Project,
];

const AGENT_SESSION_CATCHUP_RESOURCES: &[ResourceKind] = &[
    ResourceKind::Issue,
    ResourceKind::Comment,
    ResourceKind::Project,
    ResourceKind::AgentSession,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResubscribeOutcome {
    Ignored,
    Resubscribed,
    Reconnect,
}

struct PendingDeliveryItem {
    event: NormalizedLinearEvent,
    has_server_timestamp: bool,
    secondary_dedupe_key: Option<String>,
    catchup_batch_id: Option<u64>,
}

struct ExtractedEvent {
    event: NormalizedLinearEvent,
    has_server_timestamp: bool,
    secondary_dedupe_key: Option<String>,
}

struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

/// Outbound `tokio-tungstenite` client speaking `graphql-transport-ws` with reconnect + catch-up.
#[derive(Debug, Clone)]
pub struct LinearSubscriptionClient {
    config: LinearSubscriptionConfig,
    suppressed_live_creation_observer: Option<mpsc::Sender<NormalizedLinearEvent>>,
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

    fn ws_config(&self) -> WebSocketConfig {
        let mut ws_config = WebSocketConfig::default();
        ws_config.max_message_size = Some(self.config.max_ws_message_bytes);
        ws_config.max_frame_size = Some(self.config.max_ws_message_bytes);
        ws_config
    }

    fn control_io_timeout(&self) -> Duration {
        self.config
            .handshake_timeout
            .min(self.config.keepalive_timeout)
    }

    /// Probes the configured WebSocket endpoint for `graphql-transport-ws` upgrade,
    /// `connection_init`/`connection_ack` handshake, and `ping`/`pong` keepalive support.
    pub async fn probe_websocket_endpoint(&self) -> WebSocketProbeResult {
        self.probe_websocket_endpoint_with_subscription(None).await
    }

    /// Probes the configured WebSocket endpoint for `graphql-transport-ws` upgrade,
    /// `connection_init`/`connection_ack` handshake, `ping`/`pong` keepalive, and optionally
    /// verifies that a representative `subscribe` operation is accepted.
    pub async fn probe_websocket_endpoint_with_subscription(
        &self,
        probe_operation: Option<&SubscriptionOperation>,
    ) -> WebSocketProbeResult {
        let started = Instant::now();
        let io_timeout = self.control_io_timeout();
        let raw_secret = self.config.auth.raw_secret();

        let request = match self.build_ws_request() {
            Ok(req) => req,
            Err(err) => {
                return WebSocketProbeResult {
                    ws_url: self.config.ws_url.clone(),
                    requested_subprotocol: GRAPHQL_TRANSPORT_WS_PROTOCOL.to_string(),
                    upgrade_succeeded: false,
                    http_status: None,
                    negotiated_subprotocol: None,
                    response_headers: BTreeMap::new(),
                    connection_ack_received: false,
                    handshake_latency_ms: None,
                    keepalive_pong_received: false,
                    keepalive_rtt_ms: None,
                    subscribe_accepted: None,
                    subscribe_error: None,
                    response_body_snippet: None,
                    error: Some(redact_secret_occurrences(&err.to_string(), raw_secret)),
                };
            }
        };

        let connect_result = timeout(
            self.config.handshake_timeout,
            connect_async_with_config(request, Some(self.ws_config()), false),
        )
        .await;
        let (mut ws_stream, response) = match connect_result {
            Ok(Ok(pair)) => pair,
            Ok(Err(WsError::Http(resp))) => {
                let status = resp.status().as_u16();
                let headers = extract_safe_headers(resp.headers(), raw_secret);
                let negotiated = headers.get("sec-websocket-protocol").cloned();
                let body_snippet = resp.body().as_ref().map(|bytes| {
                    let raw = String::from_utf8_lossy(bytes);
                    truncate_snippet(&redact_secret_occurrences(&raw, raw_secret), 300)
                });
                return WebSocketProbeResult {
                    ws_url: self.config.ws_url.clone(),
                    requested_subprotocol: GRAPHQL_TRANSPORT_WS_PROTOCOL.to_string(),
                    upgrade_succeeded: false,
                    http_status: Some(status),
                    negotiated_subprotocol: negotiated,
                    response_headers: headers,
                    connection_ack_received: false,
                    handshake_latency_ms: Some(
                        u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    ),
                    keepalive_pong_received: false,
                    keepalive_rtt_ms: None,
                    subscribe_accepted: None,
                    subscribe_error: None,
                    response_body_snippet: body_snippet,
                    error: Some(format!(
                        "WebSocket HTTP upgrade rejected with status {status}"
                    )),
                };
            }
            Ok(Err(err)) => {
                return WebSocketProbeResult {
                    ws_url: self.config.ws_url.clone(),
                    requested_subprotocol: GRAPHQL_TRANSPORT_WS_PROTOCOL.to_string(),
                    upgrade_succeeded: false,
                    http_status: None,
                    negotiated_subprotocol: None,
                    response_headers: BTreeMap::new(),
                    connection_ack_received: false,
                    handshake_latency_ms: Some(
                        u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    ),
                    keepalive_pong_received: false,
                    keepalive_rtt_ms: None,
                    subscribe_accepted: None,
                    subscribe_error: None,
                    response_body_snippet: None,
                    error: Some(redact_secret_occurrences(&err.to_string(), raw_secret)),
                };
            }
            Err(_) => {
                return WebSocketProbeResult {
                    ws_url: self.config.ws_url.clone(),
                    requested_subprotocol: GRAPHQL_TRANSPORT_WS_PROTOCOL.to_string(),
                    upgrade_succeeded: false,
                    http_status: None,
                    negotiated_subprotocol: None,
                    response_headers: BTreeMap::new(),
                    connection_ack_received: false,
                    handshake_latency_ms: Some(
                        u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    ),
                    keepalive_pong_received: false,
                    keepalive_rtt_ms: None,
                    subscribe_accepted: None,
                    subscribe_error: None,
                    response_body_snippet: None,
                    error: Some(format!(
                        "WebSocket connect timed out after {:?}",
                        self.config.handshake_timeout
                    )),
                };
            }
        };

        let http_status = Some(response.status().as_u16());
        let headers = extract_safe_headers(response.headers(), raw_secret);
        let negotiated_subprotocol = headers.get("sec-websocket-protocol").cloned();

        let ack_result = perform_handshake(
            &mut ws_stream,
            &self.config.auth.authorization_header_value(),
            self.config.handshake_timeout,
            raw_secret,
        )
        .await;

        let handshake_latency_ms =
            Some(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX));

        if let Err(err) = ack_result {
            // Drop socket directly on handshake error/timeout instead of risking an untimed close.
            drop(ws_stream);
            return WebSocketProbeResult {
                ws_url: self.config.ws_url.clone(),
                requested_subprotocol: GRAPHQL_TRANSPORT_WS_PROTOCOL.to_string(),
                upgrade_succeeded: true,
                http_status,
                negotiated_subprotocol,
                response_headers: headers,
                connection_ack_received: false,
                handshake_latency_ms,
                keepalive_pong_received: false,
                keepalive_rtt_ms: None,
                subscribe_accepted: None,
                subscribe_error: None,
                response_body_snippet: None,
                error: Some(redact_secret_occurrences(&err.to_string(), raw_secret)),
            };
        }

        // Verify keepalive ping/pong round trip.
        let ping_started = Instant::now();
        let ping_frame = ClientMessage::ping(Some(json!({"probe": true})))
            .to_json()
            .expect("serialize ping");
        if let Err(err) = send_ws_timed(
            &mut ws_stream,
            Message::Text(ping_frame.into()),
            io_timeout,
            raw_secret,
        )
        .await
        {
            drop(ws_stream);
            return WebSocketProbeResult {
                ws_url: self.config.ws_url.clone(),
                requested_subprotocol: GRAPHQL_TRANSPORT_WS_PROTOCOL.to_string(),
                upgrade_succeeded: true,
                http_status,
                negotiated_subprotocol,
                response_headers: headers,
                connection_ack_received: true,
                handshake_latency_ms,
                keepalive_pong_received: false,
                keepalive_rtt_ms: None,
                subscribe_accepted: None,
                subscribe_error: None,
                response_body_snippet: None,
                error: Some(redact_secret_occurrences(&err.to_string(), raw_secret)),
            };
        }

        let pong_wait = wait_for_pong(&mut ws_stream, self.config.keepalive_timeout).await;
        let (keepalive_pong_received, keepalive_rtt_ms, probe_error) = match pong_wait {
            Ok(()) => (
                true,
                Some(u64::try_from(ping_started.elapsed().as_millis()).unwrap_or(u64::MAX)),
                None,
            ),
            Err(err) => {
                drop(ws_stream);
                return WebSocketProbeResult {
                    ws_url: self.config.ws_url.clone(),
                    requested_subprotocol: GRAPHQL_TRANSPORT_WS_PROTOCOL.to_string(),
                    upgrade_succeeded: true,
                    http_status,
                    negotiated_subprotocol,
                    response_headers: headers,
                    connection_ack_received: true,
                    handshake_latency_ms,
                    keepalive_pong_received: false,
                    keepalive_rtt_ms: None,
                    subscribe_accepted: None,
                    subscribe_error: None,
                    response_body_snippet: None,
                    error: Some(redact_secret_occurrences(&err.to_string(), raw_secret)),
                };
            }
        };

        let (subscribe_accepted, subscribe_error) = if let Some(op) = probe_operation {
            match probe_subscribe_operation(
                &mut ws_stream,
                op,
                self.config.keepalive_timeout,
                io_timeout,
                raw_secret,
            )
            .await
            {
                Ok(()) => (Some(true), None),
                Err(reason) => (Some(false), Some(reason)),
            }
        } else {
            (None, None)
        };

        close_ws_gracefully(&mut ws_stream, io_timeout).await;

        WebSocketProbeResult {
            ws_url: self.config.ws_url.clone(),
            requested_subprotocol: GRAPHQL_TRANSPORT_WS_PROTOCOL.to_string(),
            upgrade_succeeded: true,
            http_status,
            negotiated_subprotocol,
            response_headers: headers,
            connection_ack_received: true,
            handshake_latency_ms,
            keepalive_pong_received,
            keepalive_rtt_ms,
            subscribe_accepted,
            subscribe_error,
            response_body_snippet: None,
            error: probe_error,
        }
    }

    /// Probes each candidate GraphQL subscription operation on its own fresh `graphql-transport-ws`
    /// connection so a server error/close on one field never poisons subsequent probes and any
    /// per-field connection/handshake error is retained as a redacted result.
    pub async fn probe_subscription_operations(
        &self,
        operations: &[(String, SubscriptionOperation)],
    ) -> Vec<AgentSubscriptionProbeResult> {
        let mut results = Vec::with_capacity(operations.len());
        let io_timeout = self.control_io_timeout();
        let raw_secret = self.config.auth.raw_secret();

        for (field_name, op) in operations {
            let request = match self.build_ws_request() {
                Ok(req) => req,
                Err(err) => {
                    results.push(AgentSubscriptionProbeResult {
                        field_name: field_name.clone(),
                        operation_id: op.id.clone(),
                        accepted: false,
                        error: Some(redact_secret_occurrences(&err.to_string(), raw_secret)),
                    });
                    continue;
                }
            };

            let (mut stream, response) = match timeout(
                self.config.handshake_timeout,
                connect_async_with_config(request, Some(self.ws_config()), false),
            )
            .await
            {
                Ok(Ok(pair)) => pair,
                Ok(Err(err)) => {
                    let classified = classify_ws_connect_error(&err, raw_secret).map_or_else(
                        || redact_secret_occurrences(&err.to_string(), raw_secret),
                        |e| e.to_string(),
                    );
                    results.push(AgentSubscriptionProbeResult {
                        field_name: field_name.clone(),
                        operation_id: op.id.clone(),
                        accepted: false,
                        error: Some(classified),
                    });
                    continue;
                }
                Err(_) => {
                    results.push(AgentSubscriptionProbeResult {
                        field_name: field_name.clone(),
                        operation_id: op.id.clone(),
                        accepted: false,
                        error: Some(format!(
                            "WebSocket connect timed out after {:?}",
                            self.config.handshake_timeout
                        )),
                    });
                    continue;
                }
            };

            let negotiated = response
                .headers()
                .get(SEC_WEBSOCKET_PROTOCOL)
                .and_then(|v| v.to_str().ok())
                .map(str::trim);
            if negotiated != Some(GRAPHQL_TRANSPORT_WS_PROTOCOL) {
                drop(stream);
                results.push(AgentSubscriptionProbeResult {
                    field_name: field_name.clone(),
                    operation_id: op.id.clone(),
                    accepted: false,
                    error: Some(format!(
                        "server negotiated WebSocket subprotocol {negotiated:?}, expected `{GRAPHQL_TRANSPORT_WS_PROTOCOL}`"
                    )),
                });
                continue;
            }

            if let Err(err) = perform_handshake(
                &mut stream,
                &self.config.auth.authorization_header_value(),
                self.config.handshake_timeout,
                raw_secret,
            )
            .await
            {
                drop(stream);
                results.push(AgentSubscriptionProbeResult {
                    field_name: field_name.clone(),
                    operation_id: op.id.clone(),
                    accepted: false,
                    error: Some(redact_secret_occurrences(&err.to_string(), raw_secret)),
                });
                continue;
            }

            match probe_subscribe_operation(
                &mut stream,
                op,
                self.config.keepalive_timeout,
                io_timeout,
                raw_secret,
            )
            .await
            {
                Ok(()) => {
                    close_ws_gracefully(&mut stream, io_timeout).await;
                    results.push(AgentSubscriptionProbeResult {
                        field_name: field_name.clone(),
                        operation_id: op.id.clone(),
                        accepted: true,
                        error: None,
                    });
                }
                Err(reason) => {
                    drop(stream);
                    results.push(AgentSubscriptionProbeResult {
                        field_name: field_name.clone(),
                        operation_id: op.id.clone(),
                        accepted: false,
                        error: Some(reason),
                    });
                }
            }
        }

        results
    }

    /// Runs the resilient outbound subscription loop with bounded exponential backoff + jitter,
    /// keepalive monitoring, duplicate suppression, and per-resource watermark catch-up.
    ///
    /// When `initial_watermark` is `Some(ts)`, catch-up runs immediately on the first established
    /// connection as well as on subsequent reconnects. When `None`, catch-up begins after the
    /// first disconnect or in-session resubscribe.
    pub async fn run_with_reconnect(
        &self,
        operations: Vec<SubscriptionOperation>,
        event_tx: mpsc::Sender<NormalizedLinearEvent>,
        control_rx: mpsc::Receiver<SessionCommand>,
        initial_watermark: Option<DateTime<Utc>>,
        catchup_client: Option<LinearHttpClient>,
        max_reconnects: Option<u32>,
    ) -> Result<SessionMetrics, LinearSyncError> {
        let initial_watermarks = if self.config.enable_agent_session_catchup {
            ResourceWatermarks::uniform_with_agent_sessions(initial_watermark)
        } else {
            ResourceWatermarks::uniform(initial_watermark)
        };
        self.run_with_reconnect_watermarks(
            operations,
            event_tx,
            control_rx,
            initial_watermarks,
            catchup_client,
            max_reconnects,
        )
        .await
    }

    /// Per-resource watermark variant of [`Self::run_with_reconnect`] allowing callers to resume
    /// directly from a previously exported `SessionMetrics::resource_watermarks` checkpoint.
    pub async fn run_with_reconnect_watermarks(
        &self,
        operations: Vec<SubscriptionOperation>,
        event_tx: mpsc::Sender<NormalizedLinearEvent>,
        mut control_rx: mpsc::Receiver<SessionCommand>,
        initial_watermarks: ResourceWatermarks,
        catchup_client: Option<LinearHttpClient>,
        max_reconnects: Option<u32>,
    ) -> Result<SessionMetrics, LinearSyncError> {
        let mut metrics = SessionMetrics::default();
        let mut backoff = BackoffState::new(self.config.backoff);
        let mut catchup_backoff = BackoffState::new(self.config.backoff);
        let mut dedupe = DedupeCache::new(self.config.dedupe_capacity, self.config.dedupe_ttl);
        let catchup_enabled = catchup_client.is_some();
        let tracked_resources = if self.config.enable_agent_session_catchup {
            AGENT_SESSION_CATCHUP_RESOURCES
        } else {
            CORE_CATCHUP_RESOURCES
        };
        let mut live_watermarks = initial_watermarks.clone();
        let mut pending_catchup = if catchup_enabled {
            initial_watermarks.select_resources(tracked_resources)
        } else {
            ResourceWatermarks::default()
        };
        // Per-resource fallback floors (with provenance) captured before the first `subscribe`
        // frame for any resource without an initial or observed watermark.
        let mut unseen_resource_floors = UnseenResourceFloors::default();
        let mut unseen_floors_initialized = false;

        let op_map: HashMap<String, SubscriptionOperation> = operations
            .iter()
            .cloned()
            .map(|op| (op.id.clone(), op))
            .collect();
        let mut observed_op_resources: HashMap<String, HashSet<ResourceKind>> = HashMap::new();
        let io_timeout = self.control_io_timeout();
        let raw_secret = self.config.auth.raw_secret();
        // Tracks `AgentSession` entity IDs whose live creation was already delivered on `event_tx`,
        // forwarded to `suppressed_fwd_tx`, or accounted as dropped so same-source duplicate replays
        // cannot flood the observer queue or double-count shed/closed drops.
        let observer_configured = self.suppressed_live_creation_observer.is_some();
        let mut live_creations_notified =
            DedupeCache::new(self.config.dedupe_capacity, self.config.dedupe_ttl);
        // Forward suppressed live `AgentSession` creations on an independent task so queued
        // notifications keep draining to the observer even during reconnect backoff or handshakes.
        // Wrapped in `AbortOnDrop` so early error returns or future cancellation never detach it.
        let suppressed_fwd_delivered = Arc::new(AtomicU64::new(0));
        let mut suppressed_fwd_enqueued: u64 = 0;
        let (mut suppressed_fwd_tx, mut suppressed_fwd_guard) = if let Some(observer) =
            self.suppressed_live_creation_observer.clone()
        {
            let (tx, mut rx) = mpsc::channel::<NormalizedLinearEvent>(MAX_PENDING_LIVE_DELIVERY);
            let delivered = Arc::clone(&suppressed_fwd_delivered);
            let handle = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        () = observer.closed() => break,
                        maybe_event = rx.recv() => {
                            let Some(event) = maybe_event else {
                                break;
                            };
                            if observer.send(event).await.is_ok() {
                                delivered.fetch_add(1, Ordering::AcqRel);
                            } else {
                                break;
                            }
                        }
                    }
                }
            });
            (Some(tx), AbortOnDrop(Some(handle)))
        } else {
            (None, AbortOnDrop(None))
        };

        loop {
            let request = self.build_ws_request()?;

            let connect_res = timeout(
                self.config.handshake_timeout,
                connect_async_with_config(request, Some(self.ws_config()), false),
            )
            .await;
            let (mut ws_stream, response) = match connect_res {
                Ok(Ok(pair)) => pair,
                Ok(Err(err)) => {
                    if let Some(fatal) = classify_ws_connect_error(&err, raw_secret) {
                        return Err(fatal);
                    }
                    tracing::warn!(
                        error = %redact_secret_occurrences(&err.to_string(), raw_secret),
                        attempt = backoff.attempt(),
                        "Linear WebSocket connect failed; scheduling reconnect"
                    );
                    if !self
                        .wait_for_reconnect(
                            &mut backoff,
                            &mut metrics,
                            &mut control_rx,
                            max_reconnects,
                        )
                        .await
                    {
                        break;
                    }
                    continue;
                }
                Err(_) => {
                    tracing::warn!(
                        timeout = ?self.config.handshake_timeout,
                        attempt = backoff.attempt(),
                        "Linear WebSocket connect timed out; scheduling reconnect"
                    );
                    if !self
                        .wait_for_reconnect(
                            &mut backoff,
                            &mut metrics,
                            &mut control_rx,
                            max_reconnects,
                        )
                        .await
                    {
                        break;
                    }
                    continue;
                }
            };

            let negotiated = response
                .headers()
                .get(SEC_WEBSOCKET_PROTOCOL)
                .and_then(|v| v.to_str().ok())
                .map(str::trim);
            if negotiated != Some(GRAPHQL_TRANSPORT_WS_PROTOCOL) {
                drop(ws_stream);
                return Err(LinearSyncError::FatalProtocolRejection {
                    code: 4406,
                    reason: format!(
                        "server negotiated WebSocket subprotocol {negotiated:?}, expected `{GRAPHQL_TRANSPORT_WS_PROTOCOL}`"
                    ),
                });
            }

            if let Err(err) = perform_handshake(
                &mut ws_stream,
                &self.config.auth.authorization_header_value(),
                self.config.handshake_timeout,
                raw_secret,
            )
            .await
            {
                drop(ws_stream);
                if is_fatal_error(&err) {
                    return Err(err);
                }
                tracing::warn!(
                    error = %redact_secret_occurrences(&err.to_string(), raw_secret),
                    "graphql-transport-ws handshake failed; scheduling reconnect"
                );
                if !self
                    .wait_for_reconnect(&mut backoff, &mut metrics, &mut control_rx, max_reconnects)
                    .await
                {
                    break;
                }
                continue;
            }

            // Snapshot a skew-safe pre-subscribe floor BEFORE sending the first `subscribe` frame
            // (preferring the WS upgrade response's HTTP `Date` header minus 1s truncation margin,
            // tagged as `UpgradeDate` until calibrated against a GraphQL catch-up `Date` header;
            // otherwise falling back to `Utc::now() - CLOCK_SKEW_SAFETY_MARGIN`). Only latch
            // `unseen_resource_floors` after all `subscribe` frames succeed so a mid-loop send
            // failure doesn't strand state.
            let pre_subscribe_captured_at = Instant::now();
            let pre_subscribe_floor = parse_http_date_header(response.headers())
                .map(|server_date| UnseenFloor {
                    ts: server_date - ChronoDuration::seconds(1),
                    source: FloorSource::UpgradeDate,
                    captured_at: pre_subscribe_captured_at,
                })
                .unwrap_or_else(|| UnseenFloor {
                    ts: local_skew_safe_floor(Utc::now()),
                    source: FloorSource::LocalFallback,
                    captured_at: pre_subscribe_captured_at,
                });

            // Subscribe before starting catch-up so events occurring during catch-up are buffered
            // on the socket and deduplicated cleanly by DedupeCache.
            let mut active_subscriptions: HashSet<String> =
                HashSet::with_capacity(operations.len());
            let mut subscribe_failed = false;
            for op in &operations {
                let frame =
                    ClientMessage::subscribe(op.id.clone(), op.payload.clone()).to_json()?;
                if let Err(err) = send_ws_timed(
                    &mut ws_stream,
                    Message::Text(frame.into()),
                    io_timeout,
                    raw_secret,
                )
                .await
                {
                    tracing::warn!(
                        operation_id = %op.id,
                        error = %redact_secret_occurrences(&err.to_string(), raw_secret),
                        "failed to send subscribe frame"
                    );
                    subscribe_failed = true;
                    break;
                }
                active_subscriptions.insert(op.id.clone());
            }
            if subscribe_failed {
                drop(ws_stream);
                if !self
                    .wait_for_reconnect(&mut backoff, &mut metrics, &mut control_rx, max_reconnects)
                    .await
                {
                    break;
                }
                continue;
            }

            if catchup_enabled && !unseen_floors_initialized {
                for &resource in tracked_resources {
                    if live_watermarks.get(resource).is_none()
                        && pending_catchup.get(resource).is_none()
                    {
                        unseen_resource_floors.set(resource, Some(pre_subscribe_floor));
                    }
                }
                unseen_floors_initialized = true;
            }

            metrics.connections_established = metrics.connections_established.saturating_add(1);
            let session_started_at = Instant::now();
            let mut backoff_reset_for_session = false;
            let mut resubscribe_attempts: HashMap<String, u32> = HashMap::new();

            tracing::info!(
                connections_established = metrics.connections_established,
                subscription_count = active_subscriptions.len(),
                "graphql-transport-ws subscriptions active"
            );

            // Active session loop: drives concurrent catch-up, backpressure-safe delivery,
            // keepalive ping/pong, and control commands simultaneously.
            let mut keepalive_tick = interval(self.config.keepalive_interval);
            keepalive_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
            // Skip immediate first tick so we don't spam a ping at t=0.
            keepalive_tick.tick().await;

            let mut awaiting_pong_since: Option<Instant> = None;
            let mut pong_check_tick = interval(Duration::from_millis(50));
            pong_check_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);

            let mut pending_delivery: VecDeque<PendingDeliveryItem> = VecDeque::new();
            let mut live_pending_count = 0_usize;
            let mut next_catchup_batch_id = 0_u64;
            let mut catchup_generation = 0_u64;
            let mut in_flight_catchup_batches: HashMap<u64, InFlightCatchUpBatch> = HashMap::new();
            let mut catchup_fut: Option<CatchUpFuture> = None;
            let mut catchup_retry_sleep: Option<Pin<Box<Sleep>>> = None;

            let mut shutdown_requested = false;
            let mut fatal_error: Option<LinearSyncError> = None;

            loop {
                if !backoff_reset_for_session
                    && awaiting_pong_since.is_none()
                    && (operations.is_empty() || !active_subscriptions.is_empty())
                    && session_started_at.elapsed() >= self.config.keepalive_interval
                {
                    backoff.reset();
                    backoff_reset_for_session = true;
                }

                if catchup_fut.is_none()
                    && catchup_retry_sleep.is_none()
                    && in_flight_catchup_batches.is_empty()
                    && !pending_catchup.is_empty()
                    && let Some(http_client) = catchup_client.as_ref()
                {
                    catchup_fut = Some(spawn_catchup_future(
                        http_client,
                        catchup_generation,
                        pending_catchup.clone(),
                        self.config.catchup_overlap,
                        self.config.catchup_limit_per_resource,
                        self.config.catchup_max_pages_per_resource,
                    ));
                }

                tokio::select! {
                    cmd = control_rx.recv() => {
                        match cmd {
                            Some(SessionCommand::Shutdown) | None => {
                                // Enforce a single total timeout budget across all `complete`
                                // frames and the closing handshake so an unresponsive socket
                                // cannot multiply `io_timeout` per subscription.
                                let _ = timeout(io_timeout, async {
                                    for id in &active_subscriptions {
                                        if let Ok(frame) =
                                            ClientMessage::complete(id.clone()).to_json()
                                            && ws_stream
                                                .send(Message::Text(frame.into()))
                                                .await
                                                .is_err()
                                        {
                                            return;
                                        }
                                    }
                                    let _ = ws_stream.close(None).await;
                                })
                                .await;
                                shutdown_requested = true;
                                break;
                            }
                            Some(SessionCommand::SimulateDisconnect) => {
                                tracing::info!("simulating outbound WebSocket disconnect");
                                close_ws_gracefully(&mut ws_stream, io_timeout).await;
                                break;
                            }
                        }
                    }
                    catchup_res = async {
                        catchup_fut
                            .as_mut()
                            .expect("catchup future guarded by is_some")
                            .await
                    }, if catchup_fut.is_some() => {
                        catchup_fut = None;
                        let (completed_gen, started_instant, completed_floor, result) =
                            catchup_res;
                        let generation_current = completed_gen == catchup_generation;
                        match result {
                            Ok(outcome) => {
                                let succeeded_floor =
                                    completed_floor.select_resources(&outcome.succeeded_resources);
                                if !outcome.succeeded_resources.is_empty() {
                                    if outcome.events.is_empty() {
                                        if generation_current {
                                            apply_catchup_completion(
                                                &mut pending_catchup,
                                                &mut unseen_resource_floors,
                                                &live_watermarks,
                                                &succeeded_floor,
                                                &outcome.resource_server_times,
                                                &outcome.resource_server_instants,
                                                tracked_resources,
                                                self.config.catchup_overlap,
                                                started_instant,
                                            );
                                        }
                                    } else {
                                        next_catchup_batch_id =
                                            next_catchup_batch_id.saturating_add(1);
                                        let batch_id = next_catchup_batch_id;
                                        in_flight_catchup_batches.insert(
                                            batch_id,
                                            InFlightCatchUpBatch {
                                                remaining: outcome.events.len(),
                                                generation: completed_gen,
                                                started_instant,
                                                succeeded_floor,
                                                resource_server_times: outcome
                                                    .resource_server_times,
                                                resource_server_instants: outcome
                                                    .resource_server_instants,
                                            },
                                        );
                                        for event in outcome.events {
                                            pending_delivery.push_back(PendingDeliveryItem {
                                                event,
                                                has_server_timestamp: true,
                                                secondary_dedupe_key: None,
                                                catchup_batch_id: Some(batch_id),
                                            });
                                        }
                                    }
                                }

                                if outcome.failed_resources.is_empty() {
                                    if generation_current {
                                        catchup_backoff.reset();
                                    }
                                } else if generation_current {
                                    let delay = catchup_backoff.next_delay();
                                    for (resource, err) in outcome.failed_resources {
                                        metrics.catchup_failures =
                                            metrics.catchup_failures.saturating_add(1);
                                        tracing::warn!(
                                            resource = ?resource,
                                            error = %redact_secret_occurrences(&err.to_string(), raw_secret),
                                            catchup_failures = metrics.catchup_failures,
                                            retry_delay_ms = delay.as_millis(),
                                            "missed-event catch-up failed for resource; retaining its recovery floor and scheduling retry"
                                        );
                                    }
                                    catchup_retry_sleep = Some(Box::pin(sleep(delay)));
                                } else {
                                    for (resource, err) in outcome.failed_resources {
                                        metrics.catchup_failures =
                                            metrics.catchup_failures.saturating_add(1);
                                        tracing::warn!(
                                            resource = ?resource,
                                            error = %redact_secret_occurrences(&err.to_string(), raw_secret),
                                            catchup_failures = metrics.catchup_failures,
                                            "superseded catch-up generation failed for resource; will run fresh sweep"
                                        );
                                    }
                                }
                            }
                            Err(err) => {
                                metrics.catchup_failures = metrics.catchup_failures.saturating_add(1);
                                if generation_current {
                                    let delay = catchup_backoff.next_delay();
                                    tracing::warn!(
                                        error = %redact_secret_occurrences(&err.to_string(), raw_secret),
                                        catchup_failures = metrics.catchup_failures,
                                        retry_delay_ms = delay.as_millis(),
                                        "missed-event catch-up query failed; retaining recovery floor and scheduling retry"
                                    );
                                    catchup_retry_sleep = Some(Box::pin(sleep(delay)));
                                } else {
                                    tracing::warn!(
                                        error = %redact_secret_occurrences(&err.to_string(), raw_secret),
                                        catchup_failures = metrics.catchup_failures,
                                        "superseded catch-up generation failed; will run fresh sweep"
                                    );
                                }
                            }
                        }
                    }
                    () = async {
                        catchup_retry_sleep
                            .as_mut()
                            .expect("catchup retry timer guarded by is_some")
                            .await
                    }, if catchup_retry_sleep.is_some() => {
                        catchup_retry_sleep = None;
                    }
                    permit = event_tx.reserve(), if !pending_delivery.is_empty() => {
                        match permit {
                            Ok(permit) => {
                                let item = pending_delivery
                                    .pop_front()
                                    .expect("pending_delivery guarded by !is_empty");
                                if item.catchup_batch_id.is_none() {
                                    live_pending_count = live_pending_count.saturating_sub(1);
                                }
                                let is_new = dedupe.record_with_alias(
                                    item.event.dedupe_key.clone(),
                                    item.secondary_dedupe_key,
                                );
                                if is_new {
                                    if item.has_server_timestamp {
                                        live_watermarks
                                            .observe(item.event.resource, item.event.updated_at);
                                        // Retain uncalibrated unseen-floor provenance while a
                                        // catch-up sweep for this resource is still pending so an
                                        // overshot floor can still be calibrated and retried.
                                        if pending_catchup.get(item.event.resource).is_none() {
                                            unseen_resource_floors.set(item.event.resource, None);
                                        }
                                    }
                                    match item.event.source {
                                        EventSource::Subscription => {
                                            metrics.subscription_events_delivered = metrics
                                                .subscription_events_delivered
                                                .saturating_add(1);
                                        }
                                        EventSource::CatchUpQuery => {
                                            metrics.catchup_events_delivered =
                                                metrics.catchup_events_delivered.saturating_add(1);
                                        }
                                    }
                                    if observer_configured
                                        && item.event.source == EventSource::Subscription
                                        && item.event.resource == ResourceKind::AgentSession
                                        && is_create_action(&item.event.action)
                                    {
                                        live_creations_notified
                                            .record(item.event.entity_id.clone());
                                    }
                                    permit.send(item.event);
                                } else {
                                    drop(permit);
                                    if observer_configured
                                        && item.event.source == EventSource::Subscription
                                        && item.event.resource == ResourceKind::AgentSession
                                        && is_create_action(&item.event.action)
                                        && live_creations_notified
                                            .record(item.event.entity_id.clone())
                                    {
                                        match suppressed_fwd_tx.as_ref() {
                                            Some(fwd_tx) => match fwd_tx.try_send(item.event) {
                                                Ok(()) => {
                                                    suppressed_fwd_enqueued =
                                                        suppressed_fwd_enqueued.saturating_add(1);
                                                }
                                                Err(mpsc::error::TrySendError::Closed(_)) => {
                                                    suppressed_fwd_tx = None;
                                                    metrics.suppressed_observer_dropped = metrics
                                                        .suppressed_observer_dropped
                                                        .saturating_add(1);
                                                    tracing::warn!(
                                                        dropped = metrics.suppressed_observer_dropped,
                                                        "suppressed live AgentSession creation observer closed; counting undelivered notification as dropped"
                                                    );
                                                }
                                                Err(mpsc::error::TrySendError::Full(_)) => {
                                                    metrics.suppressed_observer_dropped = metrics
                                                        .suppressed_observer_dropped
                                                        .saturating_add(1);
                                                    tracing::warn!(
                                                        dropped = metrics.suppressed_observer_dropped,
                                                        "suppressed live AgentSession creation forwarder queue full; shedding observer notification without disconnecting primary subscriptions"
                                                    );
                                                }
                                            },
                                            None => {
                                                metrics.suppressed_observer_dropped = metrics
                                                    .suppressed_observer_dropped
                                                    .saturating_add(1);
                                                tracing::warn!(
                                                    dropped = metrics.suppressed_observer_dropped,
                                                    "suppressed live AgentSession creation observer already closed; counting undelivered notification as dropped"
                                                );
                                            }
                                        }
                                    }
                                }

                                if let Some(batch_id) = item.catchup_batch_id {
                                    let finished_batch = if let Some(batch) =
                                        in_flight_catchup_batches.get_mut(&batch_id)
                                    {
                                        batch.remaining = batch.remaining.saturating_sub(1);
                                        if batch.remaining == 0 {
                                            in_flight_catchup_batches.remove(&batch_id)
                                        } else {
                                            None
                                        }
                                    } else {
                                        None
                                    };
                                    if let Some(batch) = finished_batch
                                        && batch.generation == catchup_generation
                                    {
                                        apply_catchup_completion(
                                            &mut pending_catchup,
                                            &mut unseen_resource_floors,
                                            &live_watermarks,
                                            &batch.succeeded_floor,
                                            &batch.resource_server_times,
                                            &batch.resource_server_instants,
                                            tracked_resources,
                                            self.config.catchup_overlap,
                                            batch.started_instant,
                                        );
                                        if pending_catchup.is_empty() {
                                            catchup_backoff.reset();
                                        }
                                    }
                                }
                            }
                            Err(_) => {
                                // Consumer dropped: exit without mutating dedupe, watermark, or
                                // delivery counters for the unsent event.
                                close_ws_gracefully(&mut ws_stream, io_timeout).await;
                                shutdown_requested = true;
                                break;
                            }
                        }
                    }
                    _ = keepalive_tick.tick() => {
                        if awaiting_pong_since.is_none() {
                            let ping_json = ClientMessage::ping(None).to_json()?;
                            if send_ws_timed(
                                &mut ws_stream,
                                Message::Text(ping_json.into()),
                                io_timeout,
                                raw_secret,
                            )
                            .await
                            .is_err()
                            {
                                drop(ws_stream);
                                break;
                            }
                            metrics.keepalive_pings_sent = metrics.keepalive_pings_sent.saturating_add(1);
                            awaiting_pong_since = Some(Instant::now());
                        }
                    }
                    _ = pong_check_tick.tick(), if awaiting_pong_since.is_some() => {
                        if let Some(sent_at) = awaiting_pong_since
                            && sent_at.elapsed() >= self.config.keepalive_timeout
                        {
                            tracing::warn!(
                                timeout = ?self.config.keepalive_timeout,
                                "keepalive pong timed out; dropping socket and reconnecting"
                            );
                            // Drop directly instead of awaiting close on an unresponsive socket.
                            drop(ws_stream);
                            break;
                        }
                    }
                    incoming = ws_stream.next() => {
                        match incoming {
                            Some(Ok(Message::Text(text))) => {
                                match ServerMessage::from_json(text.as_ref()) {
                                    Ok(ServerMessage::Ping { payload }) => {
                                        let pong_json = ClientMessage::pong(payload).to_json()?;
                                        if send_ws_timed(
                                            &mut ws_stream,
                                            Message::Text(pong_json.into()),
                                            io_timeout,
                                            raw_secret,
                                        )
                                        .await
                                        .is_err()
                                        {
                                            drop(ws_stream);
                                            break;
                                        }
                                        metrics.server_pings_answered =
                                            metrics.server_pings_answered.saturating_add(1);
                                    }
                                    Ok(ServerMessage::Pong { .. }) => {
                                        awaiting_pong_since = None;
                                        metrics.keepalive_pongs_received =
                                            metrics.keepalive_pongs_received.saturating_add(1);
                                        if !backoff_reset_for_session
                                            && (operations.is_empty()
                                                || !active_subscriptions.is_empty())
                                        {
                                            backoff.reset();
                                            backoff_reset_for_session = true;
                                        }
                                    }
                                    Ok(ServerMessage::Next { id, payload }) => {
                                        if !backoff_reset_for_session
                                            && active_subscriptions.contains(&id)
                                        {
                                            backoff.reset();
                                            backoff_reset_for_session = true;
                                        }
                                        let observed_at = Utc::now();
                                        let extracted = extract_subscription_events_detailed(
                                            &id,
                                            &payload,
                                            observed_at,
                                        );
                                        if op_map.contains_key(&id) {
                                            let observed = observed_op_resources
                                                .entry(id.clone())
                                                .or_default();
                                            for item in &extracted {
                                                if item.event.resource != ResourceKind::Unknown {
                                                    observed.insert(item.event.resource);
                                                }
                                            }
                                        }
                                        if live_pending_count.saturating_add(extracted.len())
                                            > MAX_PENDING_LIVE_DELIVERY
                                        {
                                            tracing::warn!(
                                                pending = live_pending_count,
                                                limit = MAX_PENDING_LIVE_DELIVERY,
                                                "consumer backpressure buffer exceeded; reconnecting with watermark recovery"
                                            );
                                            close_ws_gracefully(&mut ws_stream, io_timeout).await;
                                            break;
                                        }
                                        for item in extracted {
                                            live_pending_count = live_pending_count.saturating_add(1);
                                            pending_delivery.push_back(PendingDeliveryItem {
                                                event: item.event,
                                                has_server_timestamp: item.has_server_timestamp,
                                                secondary_dedupe_key: item.secondary_dedupe_key,
                                                catchup_batch_id: None,
                                            });
                                        }
                                    }
                                    Ok(ServerMessage::Error { id, payload }) => {
                                        metrics.subscription_error_count =
                                            metrics.subscription_error_count.saturating_add(1);
                                        let redacted = redact_secret_occurrences(
                                            &format!("subscription `{id}` error: {payload}"),
                                            raw_secret,
                                        );
                                        let truncated =
                                            truncate_snippet(&redacted, MAX_SUBSCRIPTION_ERROR_CHARS);
                                        if metrics.subscription_errors.len()
                                            < MAX_RETAINED_SUBSCRIPTION_ERRORS
                                        {
                                            metrics.subscription_errors.push(truncated.clone());
                                        }
                                        tracing::warn!(
                                            operation_id = %id,
                                            error = %truncated,
                                            "subscription terminated with server error"
                                        );
                                        active_subscriptions.remove(&id);
                                        match try_resubscribe_or_disconnect(
                                            &id,
                                            &op_map,
                                            &mut active_subscriptions,
                                            &mut resubscribe_attempts,
                                            &mut ws_stream,
                                            io_timeout,
                                            raw_secret,
                                        )
                                        .await?
                                        {
                                            ResubscribeOutcome::Ignored => {}
                                            ResubscribeOutcome::Resubscribed => {
                                                if catchup_enabled {
                                                    let affected = inferred_resubscribe_resources(
                                                        op_map.get(&id),
                                                        observed_op_resources.get(&id),
                                                        tracked_resources,
                                                    );
                                                    if !affected.is_empty() {
                                                        catchup_generation =
                                                            catchup_generation.saturating_add(1);
                                                        record_disconnect_floor(
                                                            &mut pending_catchup,
                                                            &live_watermarks,
                                                            &unseen_resource_floors,
                                                            tracked_resources,
                                                            &affected,
                                                        );
                                                        catchup_retry_sleep = None;
                                                    }
                                                }
                                            }
                                            ResubscribeOutcome::Reconnect => {
                                                close_ws_gracefully(&mut ws_stream, io_timeout)
                                                    .await;
                                                break;
                                            }
                                        }
                                    }
                                    Ok(ServerMessage::Complete { id }) => {
                                        tracing::warn!(
                                            operation_id = %id,
                                            "server unexpectedly completed active subscription"
                                        );
                                        active_subscriptions.remove(&id);
                                        match try_resubscribe_or_disconnect(
                                            &id,
                                            &op_map,
                                            &mut active_subscriptions,
                                            &mut resubscribe_attempts,
                                            &mut ws_stream,
                                            io_timeout,
                                            raw_secret,
                                        )
                                        .await?
                                        {
                                            ResubscribeOutcome::Ignored => {}
                                            ResubscribeOutcome::Resubscribed => {
                                                if catchup_enabled {
                                                    let affected = inferred_resubscribe_resources(
                                                        op_map.get(&id),
                                                        observed_op_resources.get(&id),
                                                        tracked_resources,
                                                    );
                                                    if !affected.is_empty() {
                                                        catchup_generation =
                                                            catchup_generation.saturating_add(1);
                                                        record_disconnect_floor(
                                                            &mut pending_catchup,
                                                            &live_watermarks,
                                                            &unseen_resource_floors,
                                                            tracked_resources,
                                                            &affected,
                                                        );
                                                        catchup_retry_sleep = None;
                                                    }
                                                }
                                            }
                                            ResubscribeOutcome::Reconnect => {
                                                close_ws_gracefully(&mut ws_stream, io_timeout)
                                                    .await;
                                                break;
                                            }
                                        }
                                    }
                                    Ok(ServerMessage::ConnectionAck { .. }) => {
                                        tracing::debug!("ignoring duplicate connection_ack");
                                    }
                                    Err(err) => {
                                        tracing::warn!(
                                            error = %redact_secret_occurrences(
                                                &err.to_string(),
                                                raw_secret,
                                            ),
                                            "ignoring malformed graphql-transport-ws frame"
                                        );
                                    }
                                }
                            }
                            Some(Ok(Message::Ping(bytes))) => {
                                if send_ws_timed(
                                    &mut ws_stream,
                                    Message::Pong(bytes),
                                    io_timeout,
                                    raw_secret,
                                )
                                .await
                                .is_err()
                                {
                                    drop(ws_stream);
                                    break;
                                }
                            }
                            Some(Ok(Message::Pong(_))) => {}
                            Some(Ok(Message::Close(frame))) => {
                                if let Some(fatal) =
                                    classify_ws_close(frame.as_ref(), raw_secret)
                                {
                                    fatal_error = Some(fatal);
                                }
                                break;
                            }
                            None => {
                                break;
                            }
                            Some(Ok(Message::Binary(_) | Message::Frame(_))) => {}
                            Some(Err(err)) => {
                                tracing::warn!(
                                    error = %redact_secret_occurrences(&err.to_string(), raw_secret),
                                    "WebSocket read error; reconnecting"
                                );
                                break;
                            }
                        }
                    }
                }
            }

            if let Some(fatal) = fatal_error {
                return Err(fatal);
            }

            if shutdown_requested {
                break;
            }

            // Preserve any older unrecovered floor while capturing the latest live watermarks
            // (and per-resource pre-subscribe fallback floors for siblings with no events yet).
            if catchup_enabled {
                record_disconnect_floor(
                    &mut pending_catchup,
                    &live_watermarks,
                    &unseen_resource_floors,
                    tracked_resources,
                    tracked_resources,
                );
            }

            if !self
                .wait_for_reconnect(&mut backoff, &mut metrics, &mut control_rx, max_reconnects)
                .await
            {
                break;
            }
        }

        drop(suppressed_fwd_tx);
        if suppressed_fwd_guard.0.is_some() {
            let timed_out = {
                let handle = suppressed_fwd_guard
                    .0
                    .as_mut()
                    .expect("forwarder handle checked Some");
                tokio::select! {
                    _ = &mut *handle => false,
                    () = sleep(io_timeout) => {
                        handle.abort();
                        let _ = (&mut *handle).await;
                        true
                    }
                }
            };
            suppressed_fwd_guard.0 = None;
            let delivered = suppressed_fwd_delivered.load(Ordering::Acquire);
            let undelivered = suppressed_fwd_enqueued.saturating_sub(delivered);
            if undelivered > 0 {
                metrics.suppressed_observer_dropped = metrics
                    .suppressed_observer_dropped
                    .saturating_add(undelivered);
                tracing::warn!(
                    timed_out,
                    undelivered,
                    dropped = metrics.suppressed_observer_dropped,
                    "suppressed live AgentSession creation forwarder exited with undelivered notifications"
                );
            }
        }

        let mut safe_checkpoint = if catchup_enabled {
            live_watermarks.min_with(&pending_catchup)
        } else {
            live_watermarks.clone()
        };
        if catchup_enabled && unseen_floors_initialized {
            // Preserve unseen-resource fallback floors on graceful shutdown / consumer drop so
            // stop-and-resume callers never skip events for quiet resources, without fabricating
            // checkpoints for unsubscribed resources or pulling server-anchored floors backward.
            let live_min = live_watermarks
                .select_resources(tracked_resources)
                .overall_min();
            for &resource in tracked_resources {
                if safe_checkpoint.get(resource).is_none()
                    && let Some(unseen) = unseen_resource_floors.get(resource)
                {
                    safe_checkpoint.set(resource, Some(effective_unseen_floor(unseen, live_min)));
                }
            }
        }
        let safe_resume_watermark = safe_checkpoint.overall_min();
        metrics.duplicates_suppressed = dedupe.suppressed_count();
        metrics.safe_resume_watermark = safe_resume_watermark;
        metrics.last_watermark = if !pending_catchup.is_empty() {
            safe_resume_watermark
        } else {
            safe_checkpoint.overall_max()
        };
        metrics.resource_watermarks = safe_checkpoint;
        Ok(metrics)
    }

    async fn wait_for_reconnect(
        &self,
        backoff: &mut BackoffState,
        metrics: &mut SessionMetrics,
        control_rx: &mut mpsc::Receiver<SessionCommand>,
        max_reconnects: Option<u32>,
    ) -> bool {
        if let Some(limit) = max_reconnects
            && metrics.reconnect_attempts >= limit
        {
            return false;
        }
        metrics.reconnect_attempts = metrics.reconnect_attempts.saturating_add(1);
        let delay = backoff.next_delay();
        tracing::info!(
            reconnect_attempt = metrics.reconnect_attempts,
            delay_ms = delay.as_millis(),
            "backing off before reconnecting"
        );

        tokio::select! {
            () = sleep(delay) => true,
            cmd = control_rx.recv() => !matches!(cmd, Some(SessionCommand::Shutdown) | None),
        }
    }

    fn build_ws_request(&self) -> Result<http::Request<()>, LinearSyncError> {
        let mut request = self
            .config
            .ws_url
            .as_str()
            .into_client_request()
            .map_err(|err| LinearSyncError::InvalidEndpoint {
                field: "LINEAR_WS_URL",
                reason: err.to_string(),
            })?;

        request.headers_mut().insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static(GRAPHQL_TRANSPORT_WS_PROTOCOL),
        );
        let auth_value = HeaderValue::from_str(&self.config.auth.authorization_header_value())
            .map_err(|_| LinearSyncError::InvalidEndpoint {
                field: self.config.auth.credential_env_key(),
                reason: "authorization header contains invalid characters".to_string(),
            })?;
        request.headers_mut().insert(AUTHORIZATION, auth_value);
        Ok(request)
    }
}

fn effective_unseen_floor(unseen: UnseenFloor, live_min: Option<DateTime<Utc>>) -> DateTime<Utc> {
    match unseen.source {
        // Floors calibrated against the GraphQL catch-up endpoint's HTTP `Date` header are
        // authoritative and must not be pulled backward by a stale sibling's watermark.
        FloorSource::CatchUpServerDate => unseen.ts,
        // Uncalibrated floors (WS upgrade `Date` or local fallback) clamp to `live_min` so
        // edge/proxy or host clock skew cannot jump ahead of observed sibling server timestamps,
        // and partial `initial_watermarks` resumes behave consistently regardless of WS headers.
        FloorSource::UpgradeDate | FloorSource::LocalFallback => match live_min {
            Some(sibling) => unseen.ts.min(sibling),
            None => unseen.ts,
        },
    }
}

fn record_disconnect_floor(
    pending_catchup: &mut ResourceWatermarks,
    live_watermarks: &ResourceWatermarks,
    unseen_resource_floors: &UnseenResourceFloors,
    tracked_resources: &[ResourceKind],
    target_resources: &[ResourceKind],
) {
    let live_min = live_watermarks
        .select_resources(tracked_resources)
        .overall_min();
    for &resource in target_resources {
        if pending_catchup.get(resource).is_some() {
            continue;
        }
        let floor = if let Some(own) = live_watermarks.get(resource) {
            Some(own)
        } else if let Some(unseen) = unseen_resource_floors.get(resource) {
            Some(effective_unseen_floor(unseen, live_min))
        } else {
            live_min
        };
        pending_catchup.set(resource, floor);
    }
}

fn local_skew_safe_floor(now: DateTime<Utc>) -> DateTime<Utc> {
    let margin = ChronoDuration::from_std(CLOCK_SKEW_SAFETY_MARGIN)
        .unwrap_or_else(|_| ChronoDuration::zero());
    now - margin
}

#[allow(clippy::too_many_arguments)]
fn apply_catchup_completion(
    pending_catchup: &mut ResourceWatermarks,
    unseen_resource_floors: &mut UnseenResourceFloors,
    live_watermarks: &ResourceWatermarks,
    succeeded_floor: &ResourceWatermarks,
    resource_server_times: &ResourceWatermarks,
    resource_server_instants: &ResourceInstants,
    tracked_resources: &[ResourceKind],
    catchup_overlap: Duration,
    catchup_started_instant: Instant,
) {
    let overlap_chrono =
        ChronoDuration::from_std(catchup_overlap).unwrap_or_else(|_| ChronoDuration::zero());
    let upgrade_tolerance = ChronoDuration::from_std(UPGRADE_DATE_CALIBRATION_TOLERANCE)
        .unwrap_or_else(|_| ChronoDuration::seconds(1));

    for &resource in tracked_resources {
        let Some(queried_floor) = succeeded_floor.get(resource) else {
            continue;
        };
        // Actual `$since` sent on the wire after applying `catchup_overlap`.
        let queried_since = queried_floor - overlap_chrono;

        let existing = unseen_resource_floors.get(resource);
        let server_sample = resource_server_times.get(resource).map(|server_ts| {
            let sample_instant = resource_server_instants
                .get(resource)
                .unwrap_or(catchup_started_instant);
            (server_ts, sample_instant)
        });

        // Calibrate any uncalibrated floor (`LocalFallback` or `UpgradeDate`) by projecting the
        // GraphQL `server_ts` back to `existing.captured_at` using monotonic elapsed time.
        // Because `fetch_resource_pages` already subtracts `request_elapsed + 1s`,
        // `calibrated_floor <= S_0 - 1s`, so comparing the actual queried `$since` against
        // `calibrated_floor + 1s <= S_0` avoids missed-event gaps under zero overlap and skips
        // redundant retries on fast matched clocks. Tradeoff: with `catchup_overlap == 0` and a
        // slow catch-up response (`request_elapsed > ~1s`), `calibrated_floor + 1s` can dip below
        // `queried_since` and trigger at most one conservative retry before promoting to
        // `CatchUpServerDate`.
        let overshoot_calibrated_floor = server_sample.and_then(|(server_ts, sample_instant)| {
            existing.and_then(|e| {
                let elapsed = sample_instant.saturating_duration_since(e.captured_at);
                let elapsed_chrono =
                    ChronoDuration::from_std(elapsed).unwrap_or_else(|_| ChronoDuration::zero());
                let calibrated_floor = server_ts - elapsed_chrono;
                match e.source {
                    FloorSource::LocalFallback => {
                        (queried_since > calibrated_floor).then_some(calibrated_floor)
                    }
                    FloorSource::UpgradeDate => (queried_since
                        > calibrated_floor + upgrade_tolerance)
                        .then_some(calibrated_floor),
                    FloorSource::CatchUpServerDate => None,
                }
            })
        });

        if let Some(calibrated_floor) = overshoot_calibrated_floor {
            if pending_catchup.get(resource) == Some(queried_floor) {
                pending_catchup.set(resource, Some(calibrated_floor));
            }
            if live_watermarks.get(resource).is_some() {
                unseen_resource_floors.set(resource, None);
            } else {
                let captured_at = existing.map_or(catchup_started_instant, |e| e.captured_at);
                unseen_resource_floors.set(
                    resource,
                    Some(UnseenFloor {
                        ts: calibrated_floor,
                        source: FloorSource::CatchUpServerDate,
                        captured_at,
                    }),
                );
            }
            continue;
        }

        if live_watermarks.get(resource).is_some() {
            unseen_resource_floors.set(resource, None);
            if pending_catchup.get(resource) == Some(queried_floor) {
                pending_catchup.set(resource, None);
            }
            continue;
        }

        if pending_catchup.get(resource) == Some(queried_floor) {
            pending_catchup.set(resource, None);
        }

        if let Some((server_ts, sample_instant)) = server_sample {
            let (next_ts, next_captured_at) = match existing {
                Some(e) if e.source == FloorSource::CatchUpServerDate && e.ts >= server_ts => {
                    (e.ts, e.captured_at)
                }
                _ => (server_ts, sample_instant),
            };
            unseen_resource_floors.set(
                resource,
                Some(UnseenFloor {
                    ts: next_ts,
                    source: FloorSource::CatchUpServerDate,
                    captured_at: next_captured_at,
                }),
            );
        }
        // When `server_sample` is `None` (no HTTP `Date` header), leave any existing unseen floor
        // (`CatchUpServerDate`, `UpgradeDate`, or `LocalFallback`) pinned at its original `ts` and
        // `captured_at` so a later dated sweep can still calibrate across the full uncalibrated
        // interval and local host time never overwrites server time.
    }
}

fn spawn_catchup_future(
    http_client: &LinearHttpClient,
    generation: u64,
    floor_snapshot: ResourceWatermarks,
    overlap: Duration,
    limit_per_resource: usize,
    max_pages_per_resource: usize,
) -> CatchUpFuture {
    let client = http_client.clone();
    let started_instant = Instant::now();
    let query_windows = floor_snapshot.with_overlap(overlap);
    Box::pin(async move {
        let result = client
            .fetch_catchup_by_resource_partial(
                &query_windows,
                limit_per_resource,
                max_pages_per_resource,
            )
            .await;
        (generation, started_instant, floor_snapshot, result)
    })
}

#[allow(clippy::too_many_arguments)]
async fn try_resubscribe_or_disconnect<S>(
    id: &str,
    op_map: &HashMap<String, SubscriptionOperation>,
    active_subscriptions: &mut HashSet<String>,
    resubscribe_attempts: &mut HashMap<String, u32>,
    ws_stream: &mut tokio_tungstenite::WebSocketStream<S>,
    io_timeout: Duration,
    raw_secret: &str,
) -> Result<ResubscribeOutcome, LinearSyncError>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let Some(op) = op_map.get(id) else {
        // Unknown/untracked operation ID: keep session alive if configured subscriptions remain.
        return if op_map.is_empty() || !active_subscriptions.is_empty() {
            Ok(ResubscribeOutcome::Ignored)
        } else {
            Ok(ResubscribeOutcome::Reconnect)
        };
    };

    let attempts = resubscribe_attempts.entry(op.id.clone()).or_insert(0);
    if *attempts >= MAX_IN_SESSION_RESUBSCRIBES {
        if !active_subscriptions.is_empty() {
            tracing::warn!(
                operation_id = %op.id,
                attempts = *attempts,
                active_remaining = active_subscriptions.len(),
                "in-session resubscribe retries exhausted; isolating terminated subscription while sibling subscriptions remain active"
            );
            return Ok(ResubscribeOutcome::Ignored);
        }
        tracing::warn!(
            operation_id = %op.id,
            attempts = *attempts,
            "in-session resubscribe retries exhausted and no active subscriptions remain; reconnecting"
        );
        return Ok(ResubscribeOutcome::Reconnect);
    }

    *attempts = attempts.saturating_add(1);
    let frame = ClientMessage::subscribe(op.id.clone(), op.payload.clone()).to_json()?;
    if let Err(err) = send_ws_timed(
        ws_stream,
        Message::Text(frame.into()),
        io_timeout,
        raw_secret,
    )
    .await
    {
        tracing::warn!(
            operation_id = %op.id,
            error = %redact_secret_occurrences(&err.to_string(), raw_secret),
            "in-session resubscribe send failed; reconnecting"
        );
        return Ok(ResubscribeOutcome::Reconnect);
    }

    active_subscriptions.insert(op.id.clone());
    tracing::info!(
        operation_id = %op.id,
        attempt = *attempts,
        "resubscribed terminated operation in-session"
    );
    Ok(ResubscribeOutcome::Resubscribed)
}

async fn send_ws_timed<S>(
    ws_stream: &mut tokio_tungstenite::WebSocketStream<S>,
    message: Message,
    io_timeout: Duration,
    raw_secret: &str,
) -> Result<(), LinearSyncError>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    timeout(io_timeout, ws_stream.send(message))
        .await
        .map_err(|_| {
            LinearSyncError::WebSocket(format!("WebSocket send timed out after {io_timeout:?}"))
        })?
        .map_err(|err| {
            LinearSyncError::WebSocket(redact_secret_occurrences(&err.to_string(), raw_secret))
        })
}

async fn close_ws_gracefully<S>(
    ws_stream: &mut tokio_tungstenite::WebSocketStream<S>,
    io_timeout: Duration,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let _ = timeout(io_timeout, ws_stream.close(None)).await;
}

fn is_fatal_error(err: &LinearSyncError) -> bool {
    matches!(
        err,
        LinearSyncError::AuthRejected { .. } | LinearSyncError::FatalProtocolRejection { .. }
    )
}

fn classify_ws_connect_error(err: &WsError, raw_secret: &str) -> Option<LinearSyncError> {
    match err {
        WsError::Protocol(WsProtocolError::SecWebSocketSubProtocolError(sub_err)) => {
            Some(LinearSyncError::FatalProtocolRejection {
                code: 4406,
                reason: format!(
                    "WebSocket subprotocol negotiation failed (expected `{GRAPHQL_TRANSPORT_WS_PROTOCOL}`): {sub_err}"
                ),
            })
        }
        WsError::Http(resp) => {
            let status = resp.status().as_u16();
            let snippet = resp
                .body()
                .as_ref()
                .map(|bytes| {
                    let raw = String::from_utf8_lossy(bytes);
                    truncate_snippet(&redact_secret_occurrences(&raw, raw_secret), 300)
                })
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| format!("HTTP upgrade rejected with status {status}"));

            match status {
                401 | 403 => Some(LinearSyncError::AuthRejected {
                    code: status,
                    reason: snippet,
                }),
                400 | 404 | 405 | 410 => Some(LinearSyncError::FatalProtocolRejection {
                    code: status,
                    reason: snippet,
                }),
                _ => None,
            }
        }
        _ => None,
    }
}

fn classify_ws_close(frame: Option<&CloseFrame>, raw_secret: &str) -> Option<LinearSyncError> {
    let frame = frame?;
    let code = u16::from(frame.code);
    let reason = if frame.reason.is_empty() {
        format!("WebSocket closed with code {code}")
    } else {
        truncate_snippet(
            &redact_secret_occurrences(frame.reason.as_ref(), raw_secret),
            300,
        )
    };
    match code {
        4401 | 4403 => Some(LinearSyncError::AuthRejected { code, reason }),
        4400 | 4406 => Some(LinearSyncError::FatalProtocolRejection { code, reason }),
        // Note: 4429 (`Too many initialisation requests`, also used by some servers/proxies for
        // transient rate limiting) falls through so exponential backoff retries safely.
        _ => None,
    }
}

async fn perform_handshake<S>(
    ws_stream: &mut tokio_tungstenite::WebSocketStream<S>,
    authorization_header: &str,
    handshake_timeout: Duration,
    raw_secret: &str,
) -> Result<(), LinearSyncError>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let init_json =
        ClientMessage::connection_init_with_authorization(authorization_header).to_json()?;

    timeout(handshake_timeout, async {
        ws_stream
            .send(Message::Text(init_json.into()))
            .await
            .map_err(|err| {
                LinearSyncError::WebSocket(redact_secret_occurrences(&err.to_string(), raw_secret))
            })?;

        while let Some(frame) = ws_stream.next().await {
            let frame = frame.map_err(|err| {
                LinearSyncError::WebSocket(redact_secret_occurrences(&err.to_string(), raw_secret))
            })?;
            match frame {
                Message::Text(text) => match ServerMessage::from_json(text.as_ref())? {
                    ServerMessage::ConnectionAck { .. } => return Ok(()),
                    ServerMessage::Ping { payload } => {
                        let pong = ClientMessage::pong(payload).to_json()?;
                        ws_stream
                            .send(Message::Text(pong.into()))
                            .await
                            .map_err(|err| {
                                LinearSyncError::WebSocket(redact_secret_occurrences(
                                    &err.to_string(),
                                    raw_secret,
                                ))
                            })?;
                    }
                    other => {
                        return Err(LinearSyncError::WebSocket(format!(
                            "unexpected frame before connection_ack: {other:?}"
                        )));
                    }
                },
                Message::Ping(bytes) => {
                    ws_stream
                        .send(Message::Pong(bytes))
                        .await
                        .map_err(|err| LinearSyncError::WebSocket(err.to_string()))?;
                }
                Message::Close(frame) => {
                    if let Some(fatal) = classify_ws_close(frame.as_ref(), raw_secret) {
                        return Err(fatal);
                    }
                    return Err(LinearSyncError::WebSocket(format!(
                        "server closed connection before connection_ack: {frame:?}"
                    )));
                }
                _ => {}
            }
        }
        Err(LinearSyncError::WebSocket(
            "WebSocket closed before connection_ack".to_string(),
        ))
    })
    .await
    .map_err(|_| LinearSyncError::HandshakeTimeout(handshake_timeout))?
}

async fn wait_for_pong<S>(
    ws_stream: &mut tokio_tungstenite::WebSocketStream<S>,
    keepalive_timeout: Duration,
) -> Result<(), LinearSyncError>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    timeout(keepalive_timeout, async {
        while let Some(frame) = ws_stream.next().await {
            let frame = frame.map_err(|err| LinearSyncError::WebSocket(err.to_string()))?;
            match frame {
                Message::Text(text) => match ServerMessage::from_json(text.as_ref())? {
                    ServerMessage::Pong { .. } => return Ok(()),
                    ServerMessage::Ping { payload } => {
                        let pong = ClientMessage::pong(payload).to_json()?;
                        ws_stream
                            .send(Message::Text(pong.into()))
                            .await
                            .map_err(|err| LinearSyncError::WebSocket(err.to_string()))?;
                    }
                    _ => {}
                },
                Message::Close(frame) => {
                    return Err(LinearSyncError::WebSocket(format!(
                        "server closed connection while awaiting pong: {frame:?}"
                    )));
                }
                _ => {}
            }
        }
        Err(LinearSyncError::WebSocket(
            "WebSocket closed before pong".to_string(),
        ))
    })
    .await
    .map_err(|_| LinearSyncError::KeepaliveTimeout(keepalive_timeout))?
}

/// Sends a representative `subscribe` operation followed by a `ping` barrier and verifies that
/// the server does not reject (`error`), terminate (`complete`), or close the socket before
/// responding with `pong` or `next`.
async fn probe_subscribe_operation<S>(
    ws_stream: &mut tokio_tungstenite::WebSocketStream<S>,
    operation: &SubscriptionOperation,
    probe_timeout: Duration,
    io_timeout: Duration,
    raw_secret: &str,
) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let sub_frame = ClientMessage::subscribe(operation.id.clone(), operation.payload.clone())
        .to_json()
        .map_err(|err| err.to_string())?;
    send_ws_timed(
        ws_stream,
        Message::Text(sub_frame.into()),
        io_timeout,
        raw_secret,
    )
    .await
    .map_err(|err| redact_secret_occurrences(&err.to_string(), raw_secret))?;

    let ping_frame = ClientMessage::ping(Some(json!({"subscribe_probe": true})))
        .to_json()
        .map_err(|err| err.to_string())?;
    send_ws_timed(
        ws_stream,
        Message::Text(ping_frame.into()),
        io_timeout,
        raw_secret,
    )
    .await
    .map_err(|err| redact_secret_occurrences(&err.to_string(), raw_secret))?;

    let probe_deadline = tokio::time::Instant::now() + probe_timeout;
    let mut accept_deadline: Option<tokio::time::Instant> = None;

    loop {
        let wait_until = accept_deadline
            .map(|deadline| deadline.min(probe_deadline))
            .unwrap_or(probe_deadline);

        let frame = match tokio::time::timeout_at(wait_until, ws_stream.next()).await {
            Ok(Some(Ok(frame))) => frame,
            Ok(Some(Err(err))) => {
                return Err(redact_secret_occurrences(&err.to_string(), raw_secret));
            }
            Ok(None) => return Err("WebSocket closed during subscribe probe".to_string()),
            Err(_) => {
                if accept_deadline.is_some_and(|deadline| deadline <= probe_deadline) {
                    // The full observation window after pong elapsed before `probe_deadline`.
                    break;
                }
                return Err(format!("subscribe probe timed out after {probe_timeout:?}"));
            }
        };

        match frame {
            Message::Text(text) => match ServerMessage::from_json(text.as_ref()) {
                Ok(ServerMessage::Error { id, payload }) if id == operation.id => {
                    let msg = redact_secret_occurrences(&payload.to_string(), raw_secret);
                    return Err(truncate_snippet(&msg, MAX_SUBSCRIPTION_ERROR_CHARS));
                }
                Ok(ServerMessage::Complete { id }) if id == operation.id => {
                    return Err(format!(
                        "server completed probe subscription `{id}` during subscribe probe"
                    ));
                }
                Ok(ServerMessage::Next { id, .. }) if id == operation.id => {
                    break;
                }
                Ok(ServerMessage::Pong { payload }) => {
                    if is_correlated_probe_pong(payload.as_ref()) {
                        let grace_end =
                            tokio::time::Instant::now() + SUBSCRIBE_PROBE_CORRELATED_GRACE;
                        accept_deadline = Some(match accept_deadline {
                            Some(existing) => existing.min(grace_end),
                            None => grace_end,
                        });
                    } else if is_empty_pong_payload(payload.as_ref()) && accept_deadline.is_none() {
                        let obs_end =
                            tokio::time::Instant::now() + SUBSCRIBE_PROBE_UNCORRELATED_WINDOW;
                        accept_deadline = Some(obs_end);
                    }
                }
                Ok(ServerMessage::Ping { payload }) => {
                    let pong = ClientMessage::pong(payload)
                        .to_json()
                        .map_err(|err| err.to_string())?;
                    let io_deadline = tokio::time::Instant::now() + io_timeout;
                    let send_deadline = probe_deadline.min(io_deadline);
                    tokio::time::timeout_at(
                        send_deadline,
                        ws_stream.send(Message::Text(pong.into())),
                    )
                    .await
                    .map_err(|_| {
                        if probe_deadline < io_deadline {
                            format!(
                                "subscribe probe timed out while sending pong after {probe_timeout:?}"
                            )
                        } else {
                            format!(
                                "timed out sending pong during subscribe probe after {io_timeout:?}"
                            )
                        }
                    })?
                    .map_err(|err| redact_secret_occurrences(&err.to_string(), raw_secret))?;
                }
                _ => {}
            },
            Message::Ping(bytes) => {
                let io_deadline = tokio::time::Instant::now() + io_timeout;
                let send_deadline = probe_deadline.min(io_deadline);
                tokio::time::timeout_at(send_deadline, ws_stream.send(Message::Pong(bytes)))
                    .await
                    .map_err(|_| {
                        if probe_deadline < io_deadline {
                            format!(
                                "subscribe probe timed out while sending WebSocket pong after {probe_timeout:?}"
                            )
                        } else {
                            format!(
                                "timed out sending WebSocket pong during subscribe probe after {io_timeout:?}"
                            )
                        }
                    })?
                    .map_err(|err| redact_secret_occurrences(&err.to_string(), raw_secret))?;
            }
            Message::Close(frame) => {
                return Err(redact_secret_occurrences(
                    &format!("server closed connection during subscribe probe: {frame:?}"),
                    raw_secret,
                ));
            }
            _ => {}
        }
    }

    if let Ok(complete_frame) = ClientMessage::complete(operation.id.clone()).to_json() {
        let _ = send_ws_timed(
            ws_stream,
            Message::Text(complete_frame.into()),
            io_timeout,
            raw_secret,
        )
        .await;
    }

    Ok(())
}

fn is_correlated_probe_pong(payload: Option<&Value>) -> bool {
    payload
        .and_then(|value| value.get("subscribe_probe"))
        .and_then(Value::as_bool)
        == Some(true)
}

fn is_empty_pong_payload(payload: Option<&Value>) -> bool {
    match payload {
        None | Some(Value::Null) => true,
        Some(Value::Object(map)) => map.is_empty(),
        _ => false,
    }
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

fn extract_subscription_events_detailed(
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

fn inferred_resubscribe_resources(
    op: Option<&SubscriptionOperation>,
    observed_resources: Option<&HashSet<ResourceKind>>,
    tracked_resources: &[ResourceKind],
) -> Vec<ResourceKind> {
    let Some(op) = op else {
        return Vec::new();
    };
    let Some(root_field) = extract_single_root_selection_field(
        &op.payload.query,
        op.payload.operation_name.as_deref(),
    ) else {
        // Multi-root, top-level fragment, ambiguous multi-operation document, or unparseable
        // query: fall back conservatively to all tracked resources.
        return tracked_resources.to_vec();
    };
    let static_kind = classify_resource_name(root_field);
    if static_kind == ResourceKind::Unknown {
        return tracked_resources.to_vec();
    }
    tracked_resources
        .iter()
        .copied()
        .filter(|&kind| {
            kind == static_kind
                || observed_resources.is_some_and(|observed| observed.contains(&kind))
        })
        .collect()
}

/// Extracts the single top-level root field name from the target GraphQL subscription operation,
/// scanning all top-level definitions (skipping `fragment`, `query`, and `mutation` blocks),
/// disambiguating multi-operation documents via `operation_name`, and skipping comments, strings,
/// variable/argument parentheses, directives, aliases, and nested selection sets. Returns `None`
/// whenever the target operation or its single root field cannot be uniquely identified.
fn extract_single_root_selection_field<'a>(
    query: &'a str,
    operation_name: Option<&str>,
) -> Option<&'a str> {
    let bytes = query.as_bytes();
    let len = bytes.len();
    let mut i = 0_usize;

    let skip_ws_and_comments = |idx: &mut usize| {
        while *idx < len {
            if bytes[*idx].is_ascii_whitespace() || bytes[*idx] == b',' {
                *idx += 1;
            } else if bytes[*idx] == b'#' {
                while *idx < len && bytes[*idx] != b'\n' {
                    *idx += 1;
                }
            } else {
                break;
            }
        }
    };

    let skip_string = |idx: &mut usize| -> bool {
        if *idx + 2 < len && &bytes[*idx..*idx + 3] == b"\"\"\"" {
            *idx += 3;
            while *idx + 2 < len {
                if *idx + 3 < len && &bytes[*idx..*idx + 4] == b"\\\"\"\"" {
                    *idx += 4;
                    continue;
                }
                if &bytes[*idx..*idx + 3] == b"\"\"\"" {
                    *idx += 3;
                    return true;
                }
                *idx += 1;
            }
            *idx = len;
            false
        } else {
            *idx += 1;
            while *idx < len {
                if bytes[*idx] == b'\\' {
                    *idx = (*idx + 2).min(len);
                    continue;
                }
                if bytes[*idx] == b'"' {
                    *idx += 1;
                    return true;
                }
                *idx += 1;
            }
            false
        }
    };

    let skip_parens = |idx: &mut usize| -> bool {
        let mut paren_depth = 1_usize;
        *idx += 1;
        while *idx < len && paren_depth > 0 {
            match bytes[*idx] {
                b'"' => {
                    if !skip_string(idx) {
                        return false;
                    }
                }
                b'#' => {
                    while *idx < len && bytes[*idx] != b'\n' {
                        *idx += 1;
                    }
                }
                b'(' => {
                    paren_depth += 1;
                    *idx += 1;
                }
                b')' => {
                    paren_depth -= 1;
                    *idx += 1;
                }
                _ => *idx += 1,
            }
        }
        paren_depth == 0
    };

    let scan_ident = |idx: &mut usize| -> Option<&'a str> {
        if *idx >= len || !(bytes[*idx].is_ascii_alphabetic() || bytes[*idx] == b'_') {
            return None;
        }
        let start = *idx;
        *idx += 1;
        while *idx < len && (bytes[*idx].is_ascii_alphanumeric() || bytes[*idx] == b'_') {
            *idx += 1;
        }
        Some(&query[start..*idx])
    };

    // Skips a balanced `{ ... }` block starting at `bytes[*idx] == b'{'`.
    let skip_selection_set = |idx: &mut usize| -> bool {
        if *idx >= len || bytes[*idx] != b'{' {
            return false;
        }
        let mut depth = 1_usize;
        *idx += 1;
        while *idx < len && depth > 0 {
            match bytes[*idx] {
                b'"' => {
                    if !skip_string(idx) {
                        return false;
                    }
                }
                b'#' => {
                    while *idx < len && bytes[*idx] != b'\n' {
                        *idx += 1;
                    }
                }
                b'{' => {
                    depth += 1;
                    *idx += 1;
                }
                b'}' => {
                    depth -= 1;
                    *idx += 1;
                }
                _ => *idx += 1,
            }
        }
        depth == 0
    };

    // Parses a balanced `{ ... }` selection set starting at `bytes[*idx] == b'{'`, advancing
    // past the closing `}` and returning `Ok(Some(field))` if exactly one concrete top-level
    // root field is selected, `Ok(None)` if zero/multiple/fragment selections appear at depth 1,
    // or `Err(())` if the block is syntactically unclosed/malformed.
    let parse_selection_set = |idx: &mut usize| -> Result<Option<&'a str>, ()> {
        if *idx >= len || bytes[*idx] != b'{' {
            return Err(());
        }
        *idx += 1;
        let mut depth = 1_usize;
        let mut root_field: Option<&'a str> = None;
        let mut ambiguous = false;
        while *idx < len && depth > 0 {
            skip_ws_and_comments(idx);
            if *idx >= len {
                return Err(());
            }
            match bytes[*idx] {
                b'"' => {
                    if !skip_string(idx) {
                        return Err(());
                    }
                }
                b'(' => {
                    if !skip_parens(idx) {
                        return Err(());
                    }
                }
                b'{' => {
                    depth += 1;
                    *idx += 1;
                }
                b'}' => {
                    depth -= 1;
                    *idx += 1;
                }
                b'@' => {
                    *idx += 1;
                    let _ = scan_ident(idx);
                    skip_ws_and_comments(idx);
                    if *idx < len && bytes[*idx] == b'(' && !skip_parens(idx) {
                        return Err(());
                    }
                }
                b'.' if depth == 1 => {
                    ambiguous = true;
                    *idx += 1;
                }
                _ if depth == 1 => {
                    let Some(mut field_name) = scan_ident(idx) else {
                        return Err(());
                    };
                    skip_ws_and_comments(idx);
                    if *idx < len && bytes[*idx] == b':' {
                        *idx += 1;
                        skip_ws_and_comments(idx);
                        field_name = scan_ident(idx).ok_or(())?;
                    }
                    if root_field.is_some() {
                        ambiguous = true;
                    } else {
                        root_field = Some(field_name);
                    }
                }
                _ => *idx += 1,
            }
        }
        if depth != 0 {
            return Err(());
        }
        Ok(if ambiguous { None } else { root_field })
    };

    // Skips optional variable definitions `(...)`, directives `@dir(...)`, or fragment type
    // conditions until reaching the opening `{` of the definition's selection set.
    let advance_to_brace = |idx: &mut usize| -> bool {
        while *idx < len {
            skip_ws_and_comments(idx);
            if *idx >= len {
                return false;
            }
            match bytes[*idx] {
                b'{' => return true,
                b'"' => {
                    if !skip_string(idx) {
                        return false;
                    }
                }
                b'(' => {
                    if !skip_parens(idx) {
                        return false;
                    }
                }
                b'}' => return false,
                _ => *idx += 1,
            }
        }
        false
    };

    let mut total_operations = 0_usize;
    let mut subscription_count = 0_usize;
    let mut matched_subscription_field: Option<Option<&'a str>> = None;
    let mut matched_count = 0_usize;
    let mut shorthand_field: Option<Option<&'a str>> = None;

    loop {
        skip_ws_and_comments(&mut i);
        if i >= len {
            break;
        }
        if bytes[i] == b'{' {
            total_operations += 1;
            let field = parse_selection_set(&mut i).ok()?;
            shorthand_field = Some(field);
            continue;
        }

        let keyword = scan_ident(&mut i)?;
        match keyword {
            "fragment" => {
                if !advance_to_brace(&mut i) || !skip_selection_set(&mut i) {
                    return None;
                }
            }
            "query" | "mutation" => {
                total_operations += 1;
                if !advance_to_brace(&mut i) || !skip_selection_set(&mut i) {
                    return None;
                }
            }
            "subscription" => {
                total_operations += 1;
                subscription_count += 1;
                skip_ws_and_comments(&mut i);
                let op_name = if i < len && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
                    scan_ident(&mut i)
                } else {
                    None
                };
                if !advance_to_brace(&mut i) {
                    return None;
                }
                let field = parse_selection_set(&mut i).ok()?;
                if let Some(wanted) = operation_name {
                    if op_name == Some(wanted) {
                        matched_count += 1;
                        matched_subscription_field = Some(field);
                    }
                } else {
                    matched_subscription_field = Some(field);
                }
            }
            _ => return None,
        }
    }

    if operation_name.is_some() {
        if matched_count == 1 {
            matched_subscription_field.flatten()
        } else {
            None
        }
    } else if total_operations == 1 && subscription_count == 1 {
        matched_subscription_field.flatten()
    } else if total_operations == 1 && subscription_count == 0 {
        shorthand_field.flatten()
    } else {
        None
    }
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

fn classify_resource_name(raw: &str) -> ResourceKind {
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

fn extract_safe_headers(headers: &http::HeaderMap, secret: &str) -> BTreeMap<String, String> {
    const SAFE_KEYS: &[&str] = &[
        "content-type",
        "sec-websocket-protocol",
        "server",
        "allow",
        "cf-ray",
        "x-request-id",
    ];
    let mut out = BTreeMap::new();
    for key in SAFE_KEYS {
        if let Ok(name) = HeaderName::from_bytes(key.as_bytes())
            && let Some(val) = headers.get(&name)
            && let Ok(text) = val.to_str()
        {
            out.insert((*key).to_string(), redact_secret_occurrences(text, secret));
        }
    }
    out
}

fn truncate_snippet(input: &str, max_chars: usize) -> String {
    let mut chars = input.chars();
    let snippet: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{snippet}...")
    } else {
        snippet
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let project_events =
            extract_subscription_events("project-updated", &project_payload, observed);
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
        let comment_events =
            extract_subscription_events("comment-updated", &comment_payload, observed);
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
            NormalizedLinearEvent::build_dedupe_key(
                ResourceKind::Issue,
                "iss-55",
                envelope_updated
            )
        );

        // Exact root field lookup must not match nested field names like `id` or `team`.
        assert!(default_linear_subscription_for_field("issueUpdated").is_some());
        assert!(default_linear_subscription_for_field("id").is_none());
        assert!(default_linear_subscription_for_field("team").is_none());
    }

    #[test]
    fn unseen_floor_provenance_handles_overshoot_missing_date_and_sibling_isolation() {
        let server_t0 = DateTime::parse_from_rfc3339("2026-06-01T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let server_t_plus_40s = server_t0 + ChronoDuration::seconds(40);
        let server_t_plus_600s = server_t0 + ChronoDuration::seconds(600);
        let server_t1 = DateTime::parse_from_rfc3339("2026-06-01T10:05:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let stale_sibling = DateTime::parse_from_rfc3339("2026-06-01T08:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let fast_host_floor = DateTime::parse_from_rfc3339("2026-06-01T10:04:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let t0 = Instant::now();
        let t_after_40s = t0 + Duration::from_secs(40);
        let t_after_600s = t0 + Duration::from_secs(600);

        // 1a. Overshot LocalFallback floor projects server_ts back by monotonic elapsed time
        //     (`server_t0 + 40s - 40s = server_t0`), rewinding to pre-outage time rather than
        //     reconnect time, and clears cleanly on the calibrated retry.
        let mut unseen = UnseenResourceFloors::default();
        unseen.set(
            ResourceKind::Issue,
            Some(UnseenFloor {
                ts: fast_host_floor,
                source: FloorSource::LocalFallback,
                captured_at: t0,
            }),
        );
        let mut pending = ResourceWatermarks {
            issues: Some(fast_host_floor),
            ..Default::default()
        };
        let live = ResourceWatermarks::default();
        let succeeded = pending.clone();
        let server_times = ResourceWatermarks {
            issues: Some(server_t_plus_40s),
            ..Default::default()
        };
        let server_instants = ResourceInstants {
            issues: Some(t_after_40s),
            ..Default::default()
        };

        apply_catchup_completion(
            &mut pending,
            &mut unseen,
            &live,
            &succeeded,
            &server_times,
            &server_instants,
            CORE_CATCHUP_RESOURCES,
            Duration::ZERO,
            t_after_40s,
        );
        assert_eq!(pending.issues, Some(server_t0));
        assert_eq!(
            unseen.get(ResourceKind::Issue),
            Some(UnseenFloor {
                ts: server_t0,
                source: FloorSource::CatchUpServerDate,
                captured_at: t0,
            })
        );

        // Calibrated retry from server_t0 clears pending_catchup and advances unseen floor to
        // server_t_plus_40s.
        let calibrated_succeeded = pending.clone();
        apply_catchup_completion(
            &mut pending,
            &mut unseen,
            &live,
            &calibrated_succeeded,
            &server_times,
            &server_instants,
            CORE_CATCHUP_RESOURCES,
            Duration::ZERO,
            t_after_40s,
        );
        assert_eq!(pending.issues, None);
        assert_eq!(
            unseen.get(ResourceKind::Issue),
            Some(UnseenFloor {
                ts: server_t_plus_40s,
                source: FloorSource::CatchUpServerDate,
                captured_at: t_after_40s,
            })
        );

        // 1b. Even when elapsed session/outage time exceeds `host_skew - 60s` so
        //     `queried_floor (10:04:00) <= server_ts (10:10:00)`, projecting back by `elapsed`
        //     (600s) yields `calibrated_floor = 10:00:00 < 10:04:00` and still triggers a
        //     calibrated pre-outage retry (even if a live event arrived during sweep #1).
        let mut long_unseen = UnseenResourceFloors::default();
        long_unseen.set(
            ResourceKind::Issue,
            Some(UnseenFloor {
                ts: fast_host_floor,
                source: FloorSource::LocalFallback,
                captured_at: t0,
            }),
        );
        let mut long_pending = ResourceWatermarks {
            issues: Some(fast_host_floor),
            ..Default::default()
        };
        let live_during_sweep = ResourceWatermarks {
            issues: Some(server_t_plus_600s),
            ..Default::default()
        };
        apply_catchup_completion(
            &mut long_pending,
            &mut long_unseen,
            &live_during_sweep,
            &ResourceWatermarks {
                issues: Some(fast_host_floor),
                ..Default::default()
            },
            &ResourceWatermarks {
                issues: Some(server_t_plus_600s),
                ..Default::default()
            },
            &ResourceInstants {
                issues: Some(t_after_600s),
                ..Default::default()
            },
            CORE_CATCHUP_RESOURCES,
            Duration::ZERO,
            t_after_600s,
        );
        assert_eq!(long_pending.issues, Some(server_t0));
        assert_eq!(long_unseen.get(ResourceKind::Issue), None);

        // 2a. When a subsequent sweep omits HTTP Date (None), an existing CatchUpServerDate floor
        //     is NOT overwritten by a fast local host clock.
        pending.issues = Some(server_t_plus_40s);
        let no_date = ResourceWatermarks::default();
        let no_instants = ResourceInstants::default();
        apply_catchup_completion(
            &mut pending,
            &mut unseen,
            &live,
            &ResourceWatermarks {
                issues: Some(server_t_plus_40s),
                ..Default::default()
            },
            &no_date,
            &no_instants,
            CORE_CATCHUP_RESOURCES,
            Duration::ZERO,
            t_after_600s,
        );
        assert_eq!(pending.issues, None);
        assert_eq!(
            unseen.get(ResourceKind::Issue),
            Some(UnseenFloor {
                ts: server_t_plus_40s,
                source: FloorSource::CatchUpServerDate,
                captured_at: t_after_40s,
            })
        );

        // 2b. When an undated sweep runs against a LocalFallback floor, both `ts` and the original
        //     pre-outage `captured_at` remain pinned so a later dated sweep still rewinds across
        //     the entire uncalibrated interval back to `t0`.
        let mut undated_unseen = UnseenResourceFloors::default();
        undated_unseen.set(
            ResourceKind::Issue,
            Some(UnseenFloor {
                ts: fast_host_floor,
                source: FloorSource::LocalFallback,
                captured_at: t0,
            }),
        );
        let mut undated_pending = ResourceWatermarks {
            issues: Some(fast_host_floor),
            ..Default::default()
        };
        apply_catchup_completion(
            &mut undated_pending,
            &mut undated_unseen,
            &live,
            &ResourceWatermarks {
                issues: Some(fast_host_floor),
                ..Default::default()
            },
            &no_date,
            &no_instants,
            CORE_CATCHUP_RESOURCES,
            Duration::ZERO,
            t_after_40s,
        );
        assert_eq!(undated_pending.issues, None);
        assert_eq!(
            undated_unseen.get(ResourceKind::Issue),
            Some(UnseenFloor {
                ts: fast_host_floor,
                source: FloorSource::LocalFallback,
                captured_at: t0,
            })
        );
        // Subsequent dated sweep at t0 + 600s still projects back to t0 (server_t0), not t0 + 40s.
        undated_pending.issues = Some(fast_host_floor);
        apply_catchup_completion(
            &mut undated_pending,
            &mut undated_unseen,
            &live,
            &ResourceWatermarks {
                issues: Some(fast_host_floor),
                ..Default::default()
            },
            &ResourceWatermarks {
                issues: Some(server_t_plus_600s),
                ..Default::default()
            },
            &ResourceInstants {
                issues: Some(t_after_600s),
                ..Default::default()
            },
            CORE_CATCHUP_RESOURCES,
            Duration::ZERO,
            t_after_600s,
        );
        assert_eq!(undated_pending.issues, Some(server_t0));

        // 3. UpgradeDate vs CatchUpServerDate (comparing actual queried `since = floor - overlap`
        //    against `calibrated_floor + 1s`):
        //    - With `catchup_overlap = 0`, a +2s WS proxy clock skew (`queried_floor = 10:00:01Z`,
        //      `calibrated_floor = 09:59:59.030Z`, `calibrated_floor + 1s = 10:00:00.030Z`) MUST
        //      detect overshoot and rewind to `calibrated_floor` so events at `10:00:00.500Z` are
        //      never skipped.
        let proxy_skew_floor = server_t0 + ChronoDuration::seconds(1);
        let calibrated_just_before = server_t0 - ChronoDuration::milliseconds(970);
        let server_ts_skew = calibrated_just_before + ChronoDuration::seconds(40);
        let mut proxy_unseen = UnseenResourceFloors::default();
        proxy_unseen.set(
            ResourceKind::Comment,
            Some(UnseenFloor {
                ts: proxy_skew_floor,
                source: FloorSource::UpgradeDate,
                captured_at: t0,
            }),
        );
        let mut proxy_pending = ResourceWatermarks {
            comments: Some(proxy_skew_floor),
            ..Default::default()
        };
        apply_catchup_completion(
            &mut proxy_pending,
            &mut proxy_unseen,
            &live,
            &ResourceWatermarks {
                comments: Some(proxy_skew_floor),
                ..Default::default()
            },
            &ResourceWatermarks {
                comments: Some(server_ts_skew),
                ..Default::default()
            },
            &ResourceInstants {
                comments: Some(t_after_40s),
                ..Default::default()
            },
            CORE_CATCHUP_RESOURCES,
            Duration::ZERO,
            t_after_40s,
        );
        assert_eq!(proxy_pending.comments, Some(calibrated_just_before));
        assert_eq!(
            proxy_unseen.get(ResourceKind::Comment),
            Some(UnseenFloor {
                ts: calibrated_just_before,
                source: FloorSource::CatchUpServerDate,
                captured_at: t0,
            })
        );

        //    - With default 5s `catchup_overlap`, the same +2s proxy skew already queried
        //      `since = 09:59:56Z <= calibrated_floor + 1s`, so no redundant retry is needed and
        //      it promotes directly to CatchUpServerDate.
        let mut overlap_unseen = UnseenResourceFloors::default();
        overlap_unseen.set(
            ResourceKind::Comment,
            Some(UnseenFloor {
                ts: proxy_skew_floor,
                source: FloorSource::UpgradeDate,
                captured_at: t0,
            }),
        );
        let mut overlap_pending = ResourceWatermarks {
            comments: Some(proxy_skew_floor),
            ..Default::default()
        };
        apply_catchup_completion(
            &mut overlap_pending,
            &mut overlap_unseen,
            &live,
            &ResourceWatermarks {
                comments: Some(proxy_skew_floor),
                ..Default::default()
            },
            &ResourceWatermarks {
                comments: Some(server_ts_skew),
                ..Default::default()
            },
            &ResourceInstants {
                comments: Some(t_after_40s),
                ..Default::default()
            },
            CORE_CATCHUP_RESOURCES,
            Duration::from_secs(5),
            t_after_40s,
        );
        assert_eq!(overlap_pending.comments, None);
        assert_eq!(
            overlap_unseen.get(ResourceKind::Comment),
            Some(UnseenFloor {
                ts: server_ts_skew,
                source: FloorSource::CatchUpServerDate,
                captured_at: t_after_40s,
            })
        );

        //    - A matched WS upgrade Date (within 1s truncation tolerance, `queried_floor = S_0 - 1s`,
        //      `calibrated_floor = S_0 - 2s`, `calibrated_floor + 1s = S_0 - 1s`) does NOT trigger
        //      a redundant retry even with `catchup_overlap = 0`, and promotes cleanly.
        let matched_upgrade_floor = server_t0 + ChronoDuration::seconds(1);
        let mut matched_unseen = UnseenResourceFloors::default();
        matched_unseen.set(
            ResourceKind::Project,
            Some(UnseenFloor {
                ts: matched_upgrade_floor,
                source: FloorSource::UpgradeDate,
                captured_at: t0,
            }),
        );
        let mut matched_pending = ResourceWatermarks {
            projects: Some(matched_upgrade_floor),
            ..Default::default()
        };
        apply_catchup_completion(
            &mut matched_pending,
            &mut matched_unseen,
            &live,
            &ResourceWatermarks {
                projects: Some(matched_upgrade_floor),
                ..Default::default()
            },
            &ResourceWatermarks {
                projects: Some(server_t_plus_40s),
                ..Default::default()
            },
            &ResourceInstants {
                projects: Some(t_after_40s),
                ..Default::default()
            },
            CORE_CATCHUP_RESOURCES,
            Duration::ZERO,
            t_after_40s,
        );
        assert_eq!(matched_pending.projects, None);
        assert_eq!(
            matched_unseen.get(ResourceKind::Project),
            Some(UnseenFloor {
                ts: server_t_plus_40s,
                source: FloorSource::CatchUpServerDate,
                captured_at: t_after_40s,
            })
        );

        // 4. Sibling isolation: CatchUpServerDate is NOT pulled backward by a stale sibling's
        //    watermark, whereas both uncalibrated UpgradeDate and LocalFallback clamp to live_min.
        assert_eq!(
            effective_unseen_floor(
                UnseenFloor {
                    ts: server_t1,
                    source: FloorSource::CatchUpServerDate,
                    captured_at: t0,
                },
                Some(stale_sibling)
            ),
            server_t1
        );
        assert_eq!(
            effective_unseen_floor(
                UnseenFloor {
                    ts: server_t1,
                    source: FloorSource::UpgradeDate,
                    captured_at: t0,
                },
                Some(stale_sibling)
            ),
            stale_sibling
        );
        assert_eq!(
            effective_unseen_floor(
                UnseenFloor {
                    ts: fast_host_floor,
                    source: FloorSource::LocalFallback,
                    captured_at: t0,
                },
                Some(stale_sibling)
            ),
            stale_sibling
        );
    }

    #[tokio::test]
    async fn probe_subscribe_operation_pong_write_spanning_accept_deadline_succeeds() {
        use std::io;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Mutex};
        use std::task::{Context, Poll, Waker};
        use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
        use tokio::sync::Notify;
        use tokio_tungstenite::WebSocketStream;
        use tokio_tungstenite::tungstenite::protocol::Role;

        struct GatedWriteStream {
            inner: DuplexStream,
            gate_writes: Arc<AtomicBool>,
            write_blocked: Arc<Notify>,
            write_waker: Arc<Mutex<Option<Waker>>>,
        }

        impl AsyncRead for GatedWriteStream {
            fn poll_read(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                Pin::new(&mut self.inner).poll_read(cx, buf)
            }
        }

        impl AsyncWrite for GatedWriteStream {
            fn poll_write(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                if self.gate_writes.load(Ordering::SeqCst) {
                    *self.write_waker.lock().unwrap() = Some(cx.waker().clone());
                    self.write_blocked.notify_one();
                    return Poll::Pending;
                }
                Pin::new(&mut self.inner).poll_write(cx, buf)
            }

            fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Pin::new(&mut self.inner).poll_flush(cx)
            }

            fn poll_shutdown(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<io::Result<()>> {
                Pin::new(&mut self.inner).poll_shutdown(cx)
            }
        }

        let (client_io, server_io) = tokio::io::duplex(4096);
        let gate_writes = Arc::new(AtomicBool::new(false));
        let write_blocked = Arc::new(Notify::new());
        let write_waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));

        let gated_client = GatedWriteStream {
            inner: client_io,
            gate_writes: Arc::clone(&gate_writes),
            write_blocked: Arc::clone(&write_blocked),
            write_waker: Arc::clone(&write_waker),
        };
        let mut client_ws =
            WebSocketStream::from_raw_socket(gated_client, Role::Client, None).await;
        let mut server_ws = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;

        let op = SubscriptionOperation::new("probe-sub", "subscription { issueUpdated { id } }");
        let mut probe_task = tokio::spawn(async move {
            probe_subscribe_operation(
                &mut client_ws,
                &op,
                Duration::from_secs(3),
                Duration::from_secs(2),
                "secret",
            )
            .await
        });

        let _sub = server_ws.next().await.expect("sub").expect("frame");
        let barrier = server_ws.next().await.expect("barrier").expect("frame");
        let barrier_json: Value = match barrier {
            Message::Text(t) => serde_json::from_str(t.as_ref()).expect("barrier ping JSON"),
            other => panic!("expected text barrier ping frame, got {other:?}"),
        };
        assert_eq!(
            barrier_json.get("type").and_then(Value::as_str),
            Some("ping"),
            "expected subscribe probe barrier ping, got {barrier_json}"
        );
        let barrier_payload = barrier_json.get("payload").cloned();
        assert_eq!(
            barrier_payload,
            Some(json!({ "subscribe_probe": true })),
            "barrier ping must carry correlated subscribe_probe payload so accept_deadline is 150ms"
        );
        // Correlated pong sets `accept_deadline = now + 150ms`.
        server_ws
            .send(Message::Text(
                serde_json::to_string(&ServerMessage::Pong {
                    payload: barrier_payload,
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();

        // Gate client writes and send a server ping so the client's pong write is held pending
        // across `accept_deadline` (150ms) before releasing well within `probe_deadline` (3s).
        gate_writes.store(true, Ordering::SeqCst);
        server_ws
            .send(Message::Text(
                serde_json::to_string(&ServerMessage::Ping {
                    payload: Some(json!({ "from": "server-spanning-accept" })),
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                () = write_blocked.notified() => {}
                res = &mut probe_task => {
                    panic!("probe_task exited before hitting gated pong write: {res:?}");
                }
            }
        })
        .await
        .expect("timed out waiting for client to enter gated pong write");
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(
            !probe_task.is_finished(),
            "pong write must stay bounded by probe_deadline rather than failing at accept_deadline"
        );

        gate_writes.store(false, Ordering::SeqCst);
        if let Some(waker) = write_waker.lock().unwrap().take() {
            waker.wake();
        }

        let pong_frame = server_ws.next().await.expect("pong").expect("frame");
        match pong_frame {
            Message::Text(text) => {
                let parsed: Value = serde_json::from_str(text.as_ref()).expect("json");
                assert_eq!(parsed.get("type").and_then(Value::as_str), Some("pong"));
            }
            other => panic!("expected pong text frame, got {other:?}"),
        }

        let complete_frame = server_ws.next().await.expect("complete").expect("frame");
        match complete_frame {
            Message::Text(text) => {
                let parsed: Value = serde_json::from_str(text.as_ref()).expect("json");
                assert_eq!(parsed.get("type").and_then(Value::as_str), Some("complete"));
            }
            other => panic!("expected complete text frame, got {other:?}"),
        }

        let probe_result = probe_task.await.expect("join probe task");
        assert_eq!(probe_result, Ok(()));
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
            inferred_resubscribe_resources(
                Some(&activity_op),
                None,
                AGENT_SESSION_CATCHUP_RESOURCES
            )
            .is_empty()
        );
        let session_op = SubscriptionOperation::new(
            "agent-session-created",
            "subscription { agentSessionCreated { id activities { id } } }",
        );
        assert_eq!(
            inferred_resubscribe_resources(
                Some(&session_op),
                None,
                AGENT_SESSION_CATCHUP_RESOURCES
            ),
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
            inferred_resubscribe_resources(
                Some(&misleading_id),
                None,
                AGENT_SESSION_CATCHUP_RESOURCES
            ),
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

    #[test]
    fn graphql_block_string_escape_matches_spec_section_2_9_4() {
        // `"""\""""""` contains a single escaped triple-quote followed by closing `"""`.
        let escaped_close =
            r#"subscription Watch($note: String = """\"""""" ) { issueUpdated { id } }"#;
        assert_eq!(
            extract_single_root_selection_field(escaped_close, None),
            Some("issueUpdated")
        );

        // Decoy root field after `\"""` inside a block string must NOT prematurely end the string.
        let decoy_inside_block = r#"subscription Watch($note: String = """prefix \""" } commentCreated { id } """) { issueUpdated { id } }"#;
        assert_eq!(
            extract_single_root_selection_field(decoy_inside_block, None),
            Some("issueUpdated")
        );

        // Regular backslashes inside block strings are literal characters, not 2-byte escapes.
        let literal_backslashes =
            r#"subscription Watch($p: String = """c:\foo\bar\""") { projectUpdated { id } }"#;
        // Note: trailing `\"""` is an escaped triple-quote, so the block string is unclosed -> None.
        assert_eq!(
            extract_single_root_selection_field(literal_backslashes, None),
            None
        );

        let closed_backslashes =
            r#"subscription Watch($p: String = """c:\foo\bar""") { projectUpdated { id } }"#;
        assert_eq!(
            extract_single_root_selection_field(closed_backslashes, None),
            Some("projectUpdated")
        );
    }

    #[test]
    fn inferred_resubscribe_resources_unions_live_observed_resources_for_mismatched_envelopes() {
        // Custom single-root envelope whose GraphQL field name suggests `Issue`, but at runtime
        // delivered `Comment` and `Project` envelope events.
        let mismatched_op = SubscriptionOperation::new(
            "custom-envelope",
            "subscription { issueEnvelope { action type data { id updatedAt } } }",
        );
        let observed: HashSet<ResourceKind> =
            HashSet::from([ResourceKind::Comment, ResourceKind::Project]);
        assert_eq!(
            inferred_resubscribe_resources(
                Some(&mismatched_op),
                Some(&observed),
                CORE_CATCHUP_RESOURCES,
            ),
            vec![
                ResourceKind::Issue,
                ResourceKind::Comment,
                ResourceKind::Project,
            ]
        );

        // Even when static root-field inference maps to an untracked kind (`AgentActivity`),
        // unioning live-observed `AgentSession` keeps catch-up safe on single-op resubscribe.
        let activity_named_op = SubscriptionOperation::new(
            "activity-envelope",
            "subscription { agentActivityEnvelope { action type data { id updatedAt } } }",
        );
        let observed_session: HashSet<ResourceKind> = HashSet::from([ResourceKind::AgentSession]);
        assert_eq!(
            inferred_resubscribe_resources(
                Some(&activity_named_op),
                Some(&observed_session),
                AGENT_SESSION_CATCHUP_RESOURCES,
            ),
            vec![ResourceKind::AgentSession]
        );
    }
}
