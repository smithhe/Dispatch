use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderName, HeaderValue, SEC_WEBSOCKET_PROTOCOL};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use super::{
    BackoffState, ClientMessage, DedupeCache, EventSource, GRAPHQL_TRANSPORT_WS_PROTOCOL,
    LinearHttpClient, LinearSubscriptionConfig, LinearSyncError, NormalizedLinearEvent,
    ResourceKind, ServerMessage, SubscribePayload, WatermarkTracker, json_field_shape,
    redact_secret_occurrences,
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

/// Core Linear GraphQL subscription operations covering issues, comments, and projects.
pub fn default_linear_subscriptions() -> Vec<SubscriptionOperation> {
    vec![
        SubscriptionOperation::new(
            "issue-created",
            "subscription DispatchIssueCreated { issueCreated { id createdAt updatedAt state { id name type } assignee { id } delegate { id } project { id } team { id } } }",
        ),
        SubscriptionOperation::new(
            "issue-updated",
            "subscription DispatchIssueUpdated { issueUpdated { id createdAt updatedAt state { id name type } assignee { id } delegate { id } project { id } team { id } } }",
        ),
        SubscriptionOperation::new(
            "comment-created",
            "subscription DispatchCommentCreated { commentCreated { id createdAt updatedAt issue { id } } }",
        ),
        SubscriptionOperation::new(
            "comment-updated",
            "subscription DispatchCommentUpdated { commentUpdated { id createdAt updatedAt issue { id } } }",
        ),
        SubscriptionOperation::new(
            "project-created",
            "subscription DispatchProjectCreated { projectCreated { id createdAt updatedAt status { id name type } } }",
        ),
        SubscriptionOperation::new(
            "project-updated",
            "subscription DispatchProjectUpdated { projectUpdated { id createdAt updatedAt status { id name type } } }",
        ),
    ]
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
    pub duplicates_suppressed: u64,
    pub subscription_errors: Vec<String>,
    pub last_watermark: Option<DateTime<Utc>>,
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
    pub response_body_snippet: Option<String>,
    pub error: Option<String>,
}

/// Outbound `tokio-tungstenite` client speaking `graphql-transport-ws` with reconnect + catch-up.
#[derive(Debug, Clone)]
pub struct LinearSubscriptionClient {
    config: LinearSubscriptionConfig,
}

impl LinearSubscriptionClient {
    pub fn new(config: LinearSubscriptionConfig) -> Result<Self, LinearSyncError> {
        config.validate()?;
        Ok(Self { config })
    }

    pub fn config(&self) -> &LinearSubscriptionConfig {
        &self.config
    }

    /// Probes the configured WebSocket endpoint for `graphql-transport-ws` upgrade,
    /// `connection_init`/`connection_ack` handshake, and `ping`/`pong` keepalive support.
    pub async fn probe_websocket_endpoint(&self) -> WebSocketProbeResult {
        let started = Instant::now();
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
                    response_body_snippet: None,
                    error: Some(redact_secret_occurrences(
                        &err.to_string(),
                        self.config.auth.raw_secret(),
                    )),
                };
            }
        };

        let connect_result = timeout(self.config.handshake_timeout, connect_async(request)).await;
        let (mut ws_stream, response) = match connect_result {
            Ok(Ok(pair)) => pair,
            Ok(Err(WsError::Http(resp))) => {
                let status = resp.status().as_u16();
                let headers = extract_safe_headers(resp.headers(), self.config.auth.raw_secret());
                let negotiated = headers.get("sec-websocket-protocol").cloned();
                let body_snippet = resp.body().as_ref().map(|bytes| {
                    let raw = String::from_utf8_lossy(bytes);
                    truncate_snippet(
                        &redact_secret_occurrences(&raw, self.config.auth.raw_secret()),
                        300,
                    )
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
                    response_body_snippet: None,
                    error: Some(redact_secret_occurrences(
                        &err.to_string(),
                        self.config.auth.raw_secret(),
                    )),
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
                    response_body_snippet: None,
                    error: Some(format!(
                        "WebSocket connect timed out after {:?}",
                        self.config.handshake_timeout
                    )),
                };
            }
        };

        let http_status = Some(response.status().as_u16());
        let headers = extract_safe_headers(response.headers(), self.config.auth.raw_secret());
        let negotiated_subprotocol = headers.get("sec-websocket-protocol").cloned();

        let ack_result = perform_handshake(
            &mut ws_stream,
            &self.config.auth.authorization_header_value(),
            self.config.handshake_timeout,
            self.config.auth.raw_secret(),
        )
        .await;

        let handshake_latency_ms =
            Some(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX));

        if let Err(err) = ack_result {
            let _ = ws_stream.close(None).await;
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
                response_body_snippet: None,
                error: Some(redact_secret_occurrences(
                    &err.to_string(),
                    self.config.auth.raw_secret(),
                )),
            };
        }

        // Verify keepalive ping/pong round trip.
        let ping_started = Instant::now();
        let ping_frame = ClientMessage::ping(Some(json!({"probe": true})))
            .to_json()
            .expect("serialize ping");
        if let Err(err) = ws_stream.send(Message::Text(ping_frame.into())).await {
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
                response_body_snippet: None,
                error: Some(redact_secret_occurrences(
                    &err.to_string(),
                    self.config.auth.raw_secret(),
                )),
            };
        }

        let pong_wait = wait_for_pong(&mut ws_stream, self.config.keepalive_timeout).await;
        let _ = ws_stream.close(None).await;

        match pong_wait {
            Ok(()) => WebSocketProbeResult {
                ws_url: self.config.ws_url.clone(),
                requested_subprotocol: GRAPHQL_TRANSPORT_WS_PROTOCOL.to_string(),
                upgrade_succeeded: true,
                http_status,
                negotiated_subprotocol,
                response_headers: headers,
                connection_ack_received: true,
                handshake_latency_ms,
                keepalive_pong_received: true,
                keepalive_rtt_ms: Some(
                    u64::try_from(ping_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                ),
                response_body_snippet: None,
                error: None,
            },
            Err(err) => WebSocketProbeResult {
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
                response_body_snippet: None,
                error: Some(redact_secret_occurrences(
                    &err.to_string(),
                    self.config.auth.raw_secret(),
                )),
            },
        }
    }

    /// Runs the resilient outbound subscription loop with bounded exponential backoff + jitter,
    /// keepalive monitoring, duplicate suppression, and watermark-based catch-up on reconnect.
    pub async fn run_with_reconnect(
        &self,
        operations: Vec<SubscriptionOperation>,
        event_tx: mpsc::Sender<NormalizedLinearEvent>,
        mut control_rx: mpsc::Receiver<SessionCommand>,
        initial_watermark: Option<DateTime<Utc>>,
        catchup_client: Option<LinearHttpClient>,
        max_reconnects: Option<u32>,
    ) -> Result<SessionMetrics, LinearSyncError> {
        let mut metrics = SessionMetrics::default();
        let mut backoff = BackoffState::new(self.config.backoff);
        let mut dedupe = DedupeCache::new(self.config.dedupe_capacity, self.config.dedupe_ttl);
        let mut watermark = WatermarkTracker::new(initial_watermark);

        loop {
            let is_reconnect = metrics.connections_established > 0;
            let request = self.build_ws_request()?;

            let connect_res = timeout(self.config.handshake_timeout, connect_async(request)).await;
            let mut ws_stream = match connect_res {
                Ok(Ok((stream, _response))) => stream,
                Ok(Err(err)) => {
                    tracing::warn!(
                        error = %redact_secret_occurrences(&err.to_string(), self.config.auth.raw_secret()),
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

            if let Err(err) = perform_handshake(
                &mut ws_stream,
                &self.config.auth.authorization_header_value(),
                self.config.handshake_timeout,
                self.config.auth.raw_secret(),
            )
            .await
            {
                tracing::warn!(
                    error = %redact_secret_occurrences(&err.to_string(), self.config.auth.raw_secret()),
                    "graphql-transport-ws handshake failed; scheduling reconnect"
                );
                let _ = ws_stream.close(None).await;
                if !self
                    .wait_for_reconnect(&mut backoff, &mut metrics, &mut control_rx, max_reconnects)
                    .await
                {
                    break;
                }
                continue;
            }

            metrics.connections_established = metrics.connections_established.saturating_add(1);
            backoff.reset();

            // Subscribe before catch-up so events occurring during catch-up are buffered on the socket
            // and deduplicated cleanly by DedupeCache.
            let mut subscribe_failed = false;
            for op in &operations {
                let frame =
                    ClientMessage::subscribe(op.id.clone(), op.payload.clone()).to_json()?;
                if let Err(err) = ws_stream.send(Message::Text(frame.into())).await {
                    tracing::warn!(
                        operation_id = %op.id,
                        error = %redact_secret_occurrences(&err.to_string(), self.config.auth.raw_secret()),
                        "failed to send subscribe frame"
                    );
                    subscribe_failed = true;
                    break;
                }
            }
            if subscribe_failed {
                let _ = ws_stream.close(None).await;
                if !self
                    .wait_for_reconnect(&mut backoff, &mut metrics, &mut control_rx, max_reconnects)
                    .await
                {
                    break;
                }
                continue;
            }

            tracing::info!(
                connections_established = metrics.connections_established,
                subscription_count = operations.len(),
                "graphql-transport-ws subscriptions active"
            );

            // Run missed-event gap recovery on reconnect if we have a watermark and HTTP catch-up client.
            if is_reconnect
                && let (Some(since), Some(http_client)) =
                    (watermark.current(), catchup_client.as_ref())
            {
                match http_client
                    .fetch_catchup_since(since, self.config.catchup_limit_per_resource)
                    .await
                {
                    Ok(recovered) => {
                        for event in recovered {
                            if dedupe.record(event.dedupe_key.clone()) {
                                watermark.observe(event.updated_at);
                                metrics.catchup_events_delivered =
                                    metrics.catchup_events_delivered.saturating_add(1);
                                if event_tx.send(event).await.is_err() {
                                    metrics.duplicates_suppressed = dedupe.suppressed_count();
                                    metrics.last_watermark = watermark.current();
                                    let _ = ws_stream.close(None).await;
                                    return Ok(metrics);
                                }
                            }
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            error = %redact_secret_occurrences(&err.to_string(), self.config.auth.raw_secret()),
                            "missed-event catch-up query failed after reconnect"
                        );
                    }
                }
            }

            // Active session loop.
            let mut keepalive_tick = interval(self.config.keepalive_interval);
            keepalive_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
            // Skip immediate first tick so we don't spam a ping at t=0.
            keepalive_tick.tick().await;

            let mut awaiting_pong_since: Option<Instant> = None;
            let mut pong_check_tick = interval(Duration::from_millis(50));
            pong_check_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);

            let mut shutdown_requested = false;

            loop {
                tokio::select! {
                    cmd = control_rx.recv() => {
                        match cmd {
                            Some(SessionCommand::Shutdown) | None => {
                                for op in &operations {
                                    if let Ok(frame) = ClientMessage::complete(op.id.clone()).to_json() {
                                        let _ = ws_stream.send(Message::Text(frame.into())).await;
                                    }
                                }
                                let _ = ws_stream.close(None).await;
                                shutdown_requested = true;
                                break;
                            }
                            Some(SessionCommand::SimulateDisconnect) => {
                                tracing::info!("simulating outbound WebSocket disconnect");
                                let _ = ws_stream.close(None).await;
                                break;
                            }
                        }
                    }
                    _ = keepalive_tick.tick() => {
                        if awaiting_pong_since.is_none() {
                            let ping_json = ClientMessage::ping(None).to_json()?;
                            if ws_stream.send(Message::Text(ping_json.into())).await.is_err() {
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
                                "keepalive pong timed out; reconnecting"
                            );
                            let _ = ws_stream.close(None).await;
                            break;
                        }
                    }
                    incoming = ws_stream.next() => {
                        match incoming {
                            Some(Ok(Message::Text(text))) => {
                                match ServerMessage::from_json(text.as_ref()) {
                                    Ok(ServerMessage::Ping { payload }) => {
                                        let pong_json = ClientMessage::pong(payload).to_json()?;
                                        if ws_stream.send(Message::Text(pong_json.into())).await.is_err() {
                                            break;
                                        }
                                        metrics.server_pings_answered =
                                            metrics.server_pings_answered.saturating_add(1);
                                    }
                                    Ok(ServerMessage::Pong { .. }) => {
                                        awaiting_pong_since = None;
                                        metrics.keepalive_pongs_received =
                                            metrics.keepalive_pongs_received.saturating_add(1);
                                    }
                                    Ok(ServerMessage::Next { id, payload }) => {
                                        let observed_at = Utc::now();
                                        let events = extract_subscription_events(&id, &payload, observed_at);
                                        for event in events {
                                            if dedupe.record(event.dedupe_key.clone()) {
                                                watermark.observe(event.updated_at);
                                                metrics.subscription_events_delivered =
                                                    metrics.subscription_events_delivered.saturating_add(1);
                                                if event_tx.send(event).await.is_err() {
                                                    shutdown_requested = true;
                                                    break;
                                                }
                                            }
                                        }
                                        if shutdown_requested {
                                            let _ = ws_stream.close(None).await;
                                            break;
                                        }
                                    }
                                    Ok(ServerMessage::Error { id, payload }) => {
                                        let msg = redact_secret_occurrences(
                                            &format!("subscription `{id}` error: {payload}"),
                                            self.config.auth.raw_secret(),
                                        );
                                        metrics.subscription_errors.push(msg);
                                    }
                                    Ok(ServerMessage::Complete { id }) => {
                                        tracing::info!(operation_id = %id, "server completed subscription");
                                    }
                                    Ok(ServerMessage::ConnectionAck { .. }) => {
                                        tracing::debug!("ignoring duplicate connection_ack");
                                    }
                                    Err(err) => {
                                        tracing::warn!(error = %err, "ignoring malformed graphql-transport-ws frame");
                                    }
                                }
                            }
                            Some(Ok(Message::Ping(bytes))) => {
                                if ws_stream.send(Message::Pong(bytes)).await.is_err() {
                                    break;
                                }
                            }
                            Some(Ok(Message::Pong(_))) => {}
                            Some(Ok(Message::Close(_))) | None => {
                                break;
                            }
                            Some(Ok(Message::Binary(_) | Message::Frame(_))) => {}
                            Some(Err(err)) => {
                                tracing::warn!(
                                    error = %redact_secret_occurrences(&err.to_string(), self.config.auth.raw_secret()),
                                    "WebSocket read error; reconnecting"
                                );
                                break;
                            }
                        }
                    }
                }
            }

            if shutdown_requested {
                break;
            }

            if !self
                .wait_for_reconnect(&mut backoff, &mut metrics, &mut control_rx, max_reconnects)
                .await
            {
                break;
            }
        }

        metrics.duplicates_suppressed = dedupe.suppressed_count();
        metrics.last_watermark = watermark.current();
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
                field: "LINEAR_API_KEY",
                reason: "authorization header contains invalid characters".to_string(),
            })?;
        request.headers_mut().insert(AUTHORIZATION, auth_value);
        Ok(request)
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
    ws_stream
        .send(Message::Text(init_json.into()))
        .await
        .map_err(|err| {
            LinearSyncError::WebSocket(redact_secret_occurrences(&err.to_string(), raw_secret))
        })?;

    timeout(handshake_timeout, async {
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

/// Normalizes a `graphql-transport-ws` `next` payload into one or more [`NormalizedLinearEvent`]s.
pub fn extract_subscription_events(
    operation_id: &str,
    payload: &Value,
    observed_at: DateTime<Utc>,
) -> Vec<NormalizedLinearEvent> {
    let Some(data) = payload.get("data").and_then(Value::as_object) else {
        return Vec::new();
    };

    let mut events = Vec::new();
    for (root_field, value) in data {
        let Some(obj) = value.as_object() else {
            continue;
        };

        // Support both direct entity objects (`{ id, updatedAt, ... }`) and envelope objects
        // (`{ action, type, data: { id, updatedAt, ... } }`).
        let entity = obj.get("data").and_then(Value::as_object).unwrap_or(obj);

        let resource = infer_resource_kind(obj.get("type").and_then(Value::as_str), root_field);
        let action = obj
            .get("action")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| infer_action(root_field).to_string());
        let entity_id = entity
            .get("id")
            .and_then(Value::as_str)
            .or_else(|| obj.get("id").and_then(Value::as_str))
            .unwrap_or(operation_id)
            .to_string();

        let updated_at = entity
            .get("updatedAt")
            .and_then(Value::as_str)
            .or_else(|| obj.get("updatedAt").and_then(Value::as_str))
            .or_else(|| obj.get("createdAt").and_then(Value::as_str))
            .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
            .map(|dt| dt.with_timezone(&Utc))
            .unwrap_or(observed_at);

        let dedupe_key = obj
            .get("eventId")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| {
                NormalizedLinearEvent::build_dedupe_key(resource, &entity_id, updated_at)
            });

        let mut shape_value = Value::Object(entity.clone());
        if shape_value.as_object().is_none_or(|m| m.is_empty()) {
            shape_value = value.clone();
        }

        events.push(NormalizedLinearEvent {
            dedupe_key,
            resource,
            action,
            entity_id,
            updated_at,
            observed_at,
            source: EventSource::Subscription,
            field_shape: json_field_shape(&shape_value),
        });
    }

    events
}

fn infer_resource_kind(explicit_type: Option<&str>, root_field: &str) -> ResourceKind {
    let candidate = explicit_type.unwrap_or(root_field).to_ascii_lowercase();
    if candidate.contains("comment") {
        ResourceKind::Comment
    } else if candidate.contains("project") {
        ResourceKind::Project
    } else if candidate.contains("issue") {
        ResourceKind::Issue
    } else {
        ResourceKind::Unknown
    }
}

fn infer_action(root_field: &str) -> &'static str {
    let lower = root_field.to_ascii_lowercase();
    if lower.ends_with("created") {
        "create"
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
}
