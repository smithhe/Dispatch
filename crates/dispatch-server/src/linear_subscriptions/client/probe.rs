//! Outbound WebSocket endpoint and GraphQL subscription operation probes.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use http::header::SEC_WEBSOCKET_PROTOCOL;
use serde_json::{Value, json};
use tokio::time::timeout;
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::Message;

use crate::linear_subscriptions::{
    ClientMessage, GRAPHQL_TRANSPORT_WS_PROTOCOL, ServerMessage, redact_secret_occurrences,
};

use super::transport::{
    MAX_SUBSCRIPTION_ERROR_CHARS, classify_ws_connect_error, close_ws_gracefully,
    extract_safe_headers, perform_handshake, send_ws_timed, truncate_snippet, wait_for_pong,
};
use super::types::{
    AgentSubscriptionProbeResult, LinearSubscriptionClient, SubscriptionOperation,
    WebSocketProbeResult,
};

const SUBSCRIBE_PROBE_CORRELATED_GRACE: Duration = Duration::from_millis(150);
const SUBSCRIBE_PROBE_UNCORRELATED_WINDOW: Duration = Duration::from_millis(500);

impl LinearSubscriptionClient {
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
}

/// Sends a representative `subscribe` operation followed by a `ping` barrier and verifies that
/// the server does not reject (`error`), terminate (`complete`), or close the socket before
/// responding with `pong` or `next`.
pub(super) async fn probe_subscribe_operation<S>(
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
