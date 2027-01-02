//! Resilient outbound subscription reconnect loop, backpressure delivery, and catch-up orchestration.

use std::collections::{HashMap, HashSet, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures_util::{SinkExt, StreamExt};
use http::header::SEC_WEBSOCKET_PROTOCOL;
use tokio::sync::mpsc;
use tokio::time::{MissedTickBehavior, Sleep, interval, sleep, timeout};
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Message;

use crate::linear_subscriptions::catchup::parse_http_date_header;
use crate::linear_subscriptions::{
    BackoffState, ClientMessage, DedupeCache, EventSource, GRAPHQL_TRANSPORT_WS_PROTOCOL,
    LinearHttpClient, LinearSyncError, NormalizedLinearEvent, ResourceKind, ResourceWatermarks,
    ServerMessage, is_create_action, redact_secret_occurrences,
};

use super::catchup_state::{
    AGENT_SESSION_CATCHUP_RESOURCES, CORE_CATCHUP_RESOURCES, CatchUpFuture, FloorSource,
    InFlightCatchUpBatch, UnseenFloor, UnseenResourceFloors, apply_catchup_completion,
    effective_unseen_floor, local_skew_safe_floor, record_disconnect_floor, spawn_catchup_future,
};
use super::events::extract_subscription_events_detailed;
use super::query_parser::inferred_resubscribe_resources;
use super::transport::{
    MAX_SUBSCRIPTION_ERROR_CHARS, ResubscribeOutcome, classify_ws_close, classify_ws_connect_error,
    close_ws_gracefully, is_fatal_error, perform_handshake, send_ws_timed, truncate_snippet,
    try_resubscribe_or_disconnect,
};
use super::types::{
    LinearSubscriptionClient, SessionCommand, SessionMetrics, SubscriptionOperation,
};

const MAX_RETAINED_SUBSCRIPTION_ERRORS: usize = 50;
const MAX_PENDING_LIVE_DELIVERY: usize = 1_024;

struct PendingDeliveryItem {
    event: NormalizedLinearEvent,
    has_server_timestamp: bool,
    secondary_dedupe_key: Option<String>,
    catchup_batch_id: Option<u64>,
}

struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

impl LinearSubscriptionClient {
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
}
