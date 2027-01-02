//! WebSocket request construction, `graphql-transport-ws` handshake, framing, and error classification.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderName, HeaderValue, SEC_WEBSOCKET_PROTOCOL};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::error::ProtocolError as WsProtocolError;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};

use crate::linear_subscriptions::{
    ClientMessage, GRAPHQL_TRANSPORT_WS_PROTOCOL, LinearSyncError, ServerMessage,
    redact_secret_occurrences,
};

use super::types::{LinearSubscriptionClient, SubscriptionOperation};

pub(super) const MAX_SUBSCRIPTION_ERROR_CHARS: usize = 512;
const MAX_IN_SESSION_RESUBSCRIBES: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ResubscribeOutcome {
    Ignored,
    Resubscribed,
    Reconnect,
}

impl LinearSubscriptionClient {
    pub(super) fn ws_config(&self) -> WebSocketConfig {
        let mut ws_config = WebSocketConfig::default();
        ws_config.max_message_size = Some(self.config.max_ws_message_bytes);
        ws_config.max_frame_size = Some(self.config.max_ws_message_bytes);
        ws_config
    }

    pub(super) fn control_io_timeout(&self) -> Duration {
        self.config
            .handshake_timeout
            .min(self.config.keepalive_timeout)
    }

    pub(super) fn build_ws_request(&self) -> Result<http::Request<()>, LinearSyncError> {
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

#[allow(clippy::too_many_arguments)]
pub(super) async fn try_resubscribe_or_disconnect<S>(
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

pub(super) async fn send_ws_timed<S>(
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

pub(super) async fn close_ws_gracefully<S>(
    ws_stream: &mut tokio_tungstenite::WebSocketStream<S>,
    io_timeout: Duration,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let _ = timeout(io_timeout, ws_stream.close(None)).await;
}

pub(super) fn is_fatal_error(err: &LinearSyncError) -> bool {
    matches!(
        err,
        LinearSyncError::AuthRejected { .. } | LinearSyncError::FatalProtocolRejection { .. }
    )
}

pub(super) fn classify_ws_connect_error(
    err: &WsError,
    raw_secret: &str,
) -> Option<LinearSyncError> {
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

pub(super) fn classify_ws_close(
    frame: Option<&CloseFrame>,
    raw_secret: &str,
) -> Option<LinearSyncError> {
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

pub(super) async fn perform_handshake<S>(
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

pub(super) async fn wait_for_pong<S>(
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

pub(super) fn extract_safe_headers(
    headers: &http::HeaderMap,
    secret: &str,
) -> BTreeMap<String, String> {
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

pub(super) fn truncate_snippet(input: &str, max_chars: usize) -> String {
    let mut chars = input.chars();
    let snippet: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{snippet}...")
    } else {
        snippet
    }
}
