//! WebSocket connection lifecycle, v2 handshake, and JSON-RPC transport for [`CodexAdapter`].

use std::sync::atomic::{AtomicBool, Ordering};

use dispatch_core::RuntimeKind;
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use serde_json::{Value, json};
use tokio::time::timeout;
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

use super::super::redact_secrets;
use super::super::types::RuntimeError;
use super::adapter::{CodexAdapter, CodexWsStream};
use super::protocol::{CodexThreadWire, RpcErrorBody, parse_thread_envelope};

pub(super) enum RpcCallError {
    PreSend(RuntimeError),
    ServerRejected(RuntimeError),
    PostSendAmbiguous(RuntimeError),
}

impl RpcCallError {
    pub(super) fn into_runtime_error(self) -> RuntimeError {
        match self {
            Self::PreSend(e) | Self::ServerRejected(e) | Self::PostSendAmbiguous(e) => e,
        }
    }
}

impl CodexAdapter {
    /// Sends a single JSON-RPC request frame on `stream` and reads until the matching `rpc_id`
    /// response arrives, skipping interleaved server notifications (recording activity hints) and
    /// server-initiated requests.
    async fn send_rpc_on_stream(
        &self,
        stream: &mut CodexWsStream,
        method: &'static str,
        params: Value,
        secrets: &[&str],
        on_send_attempt: Option<&AtomicBool>,
    ) -> Result<Value, RpcCallError> {
        let rpc_id = self.next_rpc_id.fetch_add(1, Ordering::Relaxed);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": rpc_id,
            "method": method,
            "params": params,
        });
        let encoded = serde_json::to_string(&payload).map_err(|err| {
            RpcCallError::PreSend(RuntimeError::Protocol {
                runtime: RuntimeKind::Codex,
                message: redact_secrets(&err.to_string(), secrets),
            })
        })?;

        if let Some(flag) = on_send_attempt {
            flag.store(true, Ordering::SeqCst);
        }
        let send_res = timeout(
            self.config.request_timeout,
            stream.send(Message::Text(encoded.into())),
        )
        .await;
        match send_res {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                // `on_send_attempt` was already recorded and `stream.send` may fail during flush
                // after bytes were already handed to the kernel socket or received by the peer;
                // treat send errors as post-send ambiguous (matching `CodexLaunchGuard::drop`).
                return Err(RpcCallError::PostSendAmbiguous(RuntimeError::Transport {
                    runtime: RuntimeKind::Codex,
                    message: redact_secrets(&err.to_string(), secrets),
                }));
            }
            Err(_) => {
                // A send timeout may occur after bytes were already handed to the kernel socket.
                return Err(RpcCallError::PostSendAmbiguous(RuntimeError::Timeout {
                    runtime: RuntimeKind::Codex,
                    operation: method,
                }));
            }
        }

        let read_result = timeout(self.config.request_timeout, async {
            while let Some(frame) = stream.next().await {
                let msg = frame.map_err(|err| {
                    RpcCallError::PostSendAmbiguous(RuntimeError::Transport {
                        runtime: RuntimeKind::Codex,
                        message: redact_secrets(&err.to_string(), secrets),
                    })
                })?;
                match msg {
                    Message::Text(text) => {
                        let parsed: Value = serde_json::from_str(text.as_str()).map_err(|err| {
                            RpcCallError::PostSendAmbiguous(RuntimeError::Protocol {
                                runtime: RuntimeKind::Codex,
                                message: redact_secrets(&err.to_string(), secrets),
                            })
                        })?;
                        if parsed.get("method").is_some() {
                            // Unsolicited notification or server-initiated request (even if its
                            // numeric `id` collides with our client `rpc_id` sequence).
                            self.record_server_notification(&parsed).await;
                            continue;
                        }
                        if parsed.get("id").and_then(Value::as_u64) != Some(rpc_id) {
                            continue;
                        }
                        if let Some(err_val) = parsed.get("error").filter(|v| !v.is_null()) {
                            let msg = if let Ok(rpc_err) =
                                serde_json::from_value::<RpcErrorBody>(err_val.clone())
                            {
                                format!("rpc error {}: {}", rpc_err.code, rpc_err.message)
                            } else {
                                format!("rpc error: {err_val}")
                            };
                            return Err(RpcCallError::ServerRejected(RuntimeError::Protocol {
                                runtime: RuntimeKind::Codex,
                                message: redact_secrets(&msg, secrets),
                            }));
                        }
                        if let Some(result) = parsed.get("result") {
                            return Ok(result.clone());
                        }
                        return Err(RpcCallError::PostSendAmbiguous(RuntimeError::Protocol {
                            runtime: RuntimeKind::Codex,
                            message: "JSON-RPC response missing both result and error fields"
                                .to_string(),
                        }));
                    }
                    Message::Ping(data) => {
                        let _ = stream.send(Message::Pong(data)).await;
                    }
                    Message::Pong(_) => {}
                    Message::Close(frame) => {
                        let reason = frame
                            .map(|f| f.reason.to_string())
                            .unwrap_or_else(|| "peer closed websocket".to_string());
                        return Err(RpcCallError::PostSendAmbiguous(RuntimeError::Transport {
                            runtime: RuntimeKind::Codex,
                            message: redact_secrets(&reason, secrets),
                        }));
                    }
                    Message::Binary(_) | Message::Frame(_) => {}
                }
            }
            Err(RpcCallError::PostSendAmbiguous(RuntimeError::Transport {
                runtime: RuntimeKind::Codex,
                message: "websocket stream ended before RPC response".to_string(),
            }))
        })
        .await;

        match read_result {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(err)) => Err(err),
            Err(_) => Err(RpcCallError::PostSendAmbiguous(RuntimeError::Timeout {
                runtime: RuntimeKind::Codex,
                operation: method,
            })),
        }
    }

    /// Opens a fresh WebSocket connection and completes the required `codex app-server` v2
    /// `initialize` request + `initialized` notification handshake.
    pub(super) async fn connect_fresh(
        &self,
        extra_secrets: &[&str],
    ) -> Result<CodexWsStream, RuntimeError> {
        let secrets = self.collect_secrets(extra_secrets);
        let mut request = self
            .config
            .ws_url
            .as_str()
            .into_client_request()
            .map_err(|err| RuntimeError::InvalidConfig {
                field: "codex.ws_url",
                reason: redact_secrets(&err.to_string(), &secrets),
            })?;

        if let Some(ref token) = self.config.auth_token {
            let mut header_val =
                HeaderValue::from_str(&token.bearer_header_value()).map_err(|_| {
                    RuntimeError::InvalidConfig {
                        field: "codex.auth_token",
                        reason: "invalid authorization header value".to_string(),
                    }
                })?;
            header_val.set_sensitive(true);
            request.headers_mut().insert(AUTHORIZATION, header_val);
        }

        let mut ws_config = WebSocketConfig::default();
        ws_config.max_message_size = Some(self.config.max_frame_bytes);
        ws_config.max_frame_size = Some(self.config.max_frame_bytes);

        let (mut stream, _resp) = timeout(
            self.config.connect_timeout,
            connect_async_with_config(request, Some(ws_config), false),
        )
        .await
        .map_err(|_| RuntimeError::Timeout {
            runtime: RuntimeKind::Codex,
            operation: "ws_connect",
        })?
        .map_err(|err| RuntimeError::Transport {
            runtime: RuntimeKind::Codex,
            message: redact_secrets(&err.to_string(), &secrets),
        })?;

        // Required Codex app-server v2 handshake: `initialize` request -> `initialized` notification.
        self.send_rpc_on_stream(
            &mut stream,
            "initialize",
            json!({
                "clientInfo": {
                    "name": "dispatch",
                    "version": env!("CARGO_PKG_VERSION"),
                }
            }),
            &secrets,
            None,
        )
        .await
        .map_err(RpcCallError::into_runtime_error)?;

        let initialized_notif = json!({
            "jsonrpc": "2.0",
            "method": "initialized",
        })
        .to_string();
        timeout(
            self.config.request_timeout,
            stream.send(Message::Text(initialized_notif.into())),
        )
        .await
        .map_err(|_| RuntimeError::Timeout {
            runtime: RuntimeKind::Codex,
            operation: "initialized",
        })?
        .map_err(|err| RuntimeError::Transport {
            runtime: RuntimeKind::Codex,
            message: redact_secrets(&err.to_string(), &secrets),
        })?;

        Ok(stream)
    }

    /// Executes a single JSON-RPC request on the cached (or freshly opened + handshaken)
    /// WebSocket connection.
    ///
    /// Distinguishes pre-send errors and explicit matched-`rpc_id` JSON-RPC rejections from
    /// post-send transport/timeout/framing errors so `launch` can fail closed with
    /// [`RuntimeError::AmbiguousLaunch`] whenever a remote thread or turn may have started.
    pub(super) async fn rpc_call(
        &self,
        method: &'static str,
        params: Value,
        force_reconnect: bool,
        extra_secrets: &[&str],
    ) -> Result<Value, RpcCallError> {
        self.rpc_call_with_send_flag(method, params, force_reconnect, extra_secrets, None)
            .await
    }

    pub(super) async fn rpc_call_with_send_flag(
        &self,
        method: &'static str,
        params: Value,
        force_reconnect: bool,
        extra_secrets: &[&str],
        on_send_attempt: Option<&AtomicBool>,
    ) -> Result<Value, RpcCallError> {
        let secrets = self.collect_secrets(extra_secrets);
        let mut guard = self.connection.lock().await;
        if force_reconnect {
            *guard = None;
        }
        // Take ownership of the pooled stream across `send_rpc_on_stream` so if this future is
        // cancelled mid-RPC, the in-flight socket is dropped cleanly rather than left pooled with
        // unread or half-written frames.
        let mut stream = match guard.take() {
            Some(existing) => existing,
            None => self
                .connect_fresh(extra_secrets)
                .await
                .map_err(RpcCallError::PreSend)?,
        };

        let res = self
            .send_rpc_on_stream(&mut stream, method, params, &secrets, on_send_attempt)
            .await;
        match res {
            Ok(val) => {
                *guard = Some(stream);
                Ok(val)
            }
            Err(RpcCallError::ServerRejected(err)) => {
                *guard = Some(stream);
                Err(RpcCallError::ServerRejected(err))
            }
            Err(err) => Err(err),
        }
    }

    pub(super) async fn read_thread_wire(
        &self,
        thread_id: &str,
        extra_secrets: &[&str],
    ) -> Result<CodexThreadWire, RuntimeError> {
        let val = self
            .rpc_call(
                "thread/read",
                json!({
                    "threadId": thread_id,
                    "includeTurns": true,
                }),
                false,
                extra_secrets,
            )
            .await
            .map_err(RpcCallError::into_runtime_error)?;
        let secrets = self.collect_secrets(extra_secrets);
        parse_thread_envelope(val, &secrets)
    }
}
