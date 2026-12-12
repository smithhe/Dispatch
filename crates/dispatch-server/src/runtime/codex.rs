//! Codex `app-server` WebSocket runtime adapter.
//!
//! Connects over `tokio-tungstenite` (pure-Rust `rustls`), enforcing `wss://` for all non-loopback
//! hosts while allowing `ws://127.0.0.1` / `localhost` / `[::1]` for local mock tests.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, ExecutionId, HostId, RuntimeKind};
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};

use super::types::{
    CheckpointAck, RuntimeError, RuntimeLaunchReceipt, RuntimeLaunchRequest, RuntimeSecret,
    RuntimeSessionHandle, RuntimeSessionStatus, RuntimeStopVerification,
};
use super::{
    DEFAULT_MAX_RESPONSE_BYTES, RuntimeAdapter, ensure_runtime_kind, evaluate_stop_verification,
    redact_secrets, validate_max_response_bytes, validate_session_id, validate_ws_endpoint_url,
};

type CodexWsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Configuration for the Codex `app-server` WebSocket runtime adapter.
#[derive(Clone)]
pub struct CodexAdapterConfig {
    /// WebSocket URL for the Codex `app-server` endpoint (`wss://` enforced on non-loopback).
    pub ws_url: String,
    /// Optional bearer token sent on the WebSocket upgrade request (redacted in `Debug`).
    pub auth_token: Option<RuntimeSecret>,
    /// Timeout for establishing the WebSocket connection.
    pub connect_timeout: Duration,
    /// Per-RPC timeout for Codex WebSocket calls.
    pub request_timeout: Duration,
    /// Maximum allowed incoming WebSocket message / frame size in bytes.
    pub max_frame_bytes: usize,
}

impl CodexAdapterConfig {
    /// Creates a new configuration targeting `ws_url` with sensible timeouts and bounds.
    pub fn new(ws_url: impl Into<String>) -> Self {
        Self {
            ws_url: ws_url.into(),
            auth_token: None,
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(15),
            max_frame_bytes: DEFAULT_MAX_RESPONSE_BYTES,
        }
    }

    /// Attaches an optional bearer token for WebSocket upgrade authentication.
    pub fn with_auth_token(mut self, token: RuntimeSecret) -> Self {
        self.auth_token = Some(token);
        self
    }

    /// Validates URL scheme security, timeouts, frame limits, and token safety.
    pub fn validate(&self) -> Result<(), RuntimeError> {
        validate_ws_endpoint_url("codex.ws_url", &self.ws_url)?;
        if let Some(ref token) = self.auth_token {
            token.validate_header_safe("codex.auth_token")?;
        }
        if self.connect_timeout.is_zero() {
            return Err(RuntimeError::InvalidConfig {
                field: "codex.connect_timeout",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }
        if self.request_timeout.is_zero() {
            return Err(RuntimeError::InvalidConfig {
                field: "codex.request_timeout",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }
        validate_max_response_bytes("codex.max_frame_bytes", self.max_frame_bytes)?;
        Ok(())
    }
}

impl fmt::Debug for CodexAdapterConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodexAdapterConfig")
            .field("ws_url", &self.ws_url)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("max_frame_bytes", &self.max_frame_bytes)
            .finish()
    }
}

/// Codex `app-server` runtime adapter communicating over JSON-RPC WebSocket frames.
pub struct CodexAdapter {
    config: CodexAdapterConfig,
    connection: Mutex<Option<CodexWsStream>>,
    idempotency: Mutex<HashMap<String, RuntimeSessionHandle>>,
    next_rpc_id: AtomicU64,
}

impl fmt::Debug for CodexAdapter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodexAdapter")
            .field("config", &self.config)
            .finish()
    }
}

enum RpcCallError {
    PreSend(RuntimeError),
    ServerRejected(RuntimeError),
    PostSendAmbiguous(RuntimeError),
}

impl RpcCallError {
    fn into_runtime_error(self) -> RuntimeError {
        match self {
            Self::PreSend(e) | Self::ServerRejected(e) | Self::PostSendAmbiguous(e) => e,
        }
    }
}

impl CodexAdapter {
    /// Validates `config` and constructs a new [`CodexAdapter`].
    pub fn new(config: CodexAdapterConfig) -> Result<Self, RuntimeError> {
        config.validate()?;
        Ok(Self {
            config,
            connection: Mutex::new(None),
            idempotency: Mutex::new(HashMap::new()),
            next_rpc_id: AtomicU64::new(1),
        })
    }

    fn collect_secrets<'a>(&'a self, extra: &'a [&'a str]) -> Vec<&'a str> {
        let mut secrets = Vec::with_capacity(extra.len() + 1);
        if let Some(ref token) = self.config.auth_token
            && !token.is_empty()
        {
            secrets.push(token.expose());
        }
        secrets.extend_from_slice(extra);
        secrets
    }

    async fn connect_fresh(&self, extra_secrets: &[&str]) -> Result<CodexWsStream, RuntimeError> {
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
            let header_val = HeaderValue::from_str(&token.bearer_header_value()).map_err(|_| {
                RuntimeError::InvalidConfig {
                    field: "codex.auth_token",
                    reason: "invalid authorization header value".to_string(),
                }
            })?;
            request.headers_mut().insert(AUTHORIZATION, header_val);
        }

        let mut ws_config = WebSocketConfig::default();
        ws_config.max_message_size = Some(self.config.max_frame_bytes);
        ws_config.max_frame_size = Some(self.config.max_frame_bytes);

        let (stream, _resp) = timeout(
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

        Ok(stream)
    }

    /// Executes a single JSON-RPC request on the cached (or freshly opened) WebSocket connection.
    ///
    /// Distinguishes pre-send errors and explicit matched-`rpc_id` JSON-RPC rejections from
    /// post-send transport/timeout/framing errors so `launch` can fail closed with
    /// [`RuntimeError::AmbiguousLaunch`] whenever a remote thread may already have started.
    async fn rpc_call(
        &self,
        method: &'static str,
        params: Value,
        force_reconnect: bool,
        extra_secrets: &[&str],
    ) -> Result<Value, RpcCallError> {
        let secrets = self.collect_secrets(extra_secrets);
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
                message: redact_secrets(&err.to_string(), &secrets),
            })
        })?;

        let mut guard = self.connection.lock().await;
        if force_reconnect {
            *guard = None;
        }
        if guard.is_none() {
            let fresh = self
                .connect_fresh(extra_secrets)
                .await
                .map_err(RpcCallError::PreSend)?;
            *guard = Some(fresh);
        }

        let stream = guard.as_mut().expect("connection initialized above");
        let send_res = timeout(
            self.config.request_timeout,
            stream.send(Message::Text(encoded.into())),
        )
        .await;
        match send_res {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                *guard = None;
                return Err(RpcCallError::PreSend(RuntimeError::Transport {
                    runtime: RuntimeKind::Codex,
                    message: redact_secrets(&err.to_string(), &secrets),
                }));
            }
            Err(_) => {
                *guard = None;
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
                        message: redact_secrets(&err.to_string(), &secrets),
                    })
                })?;
                match msg {
                    Message::Text(text) => {
                        let parsed: Value = serde_json::from_str(text.as_str()).map_err(|err| {
                            RpcCallError::PostSendAmbiguous(RuntimeError::Protocol {
                                runtime: RuntimeKind::Codex,
                                message: redact_secrets(&err.to_string(), &secrets),
                            })
                        })?;
                        if parsed.get("method").is_some()
                            || parsed.get("id").and_then(Value::as_u64) != Some(rpc_id)
                        {
                            // Unsolicited notification or server-initiated request (even if its
                            // numeric `id` collides with our client `rpc_id` sequence); skip
                            // without failing or desynchronizing this RPC.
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
                                message: redact_secrets(&msg, &secrets),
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
                            message: redact_secrets(&reason, &secrets),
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
            Ok(Err(err)) => {
                // Drop the pooled socket on transport OR framing/desync errors so unread
                // responses for `rpc_id` cannot poison subsequent RPC calls.
                if !matches!(err, RpcCallError::ServerRejected(_)) {
                    *guard = None;
                }
                Err(err)
            }
            Err(_) => {
                *guard = None;
                Err(RpcCallError::PostSendAmbiguous(RuntimeError::Timeout {
                    runtime: RuntimeKind::Codex,
                    operation: method,
                }))
            }
        }
    }

    /// Forces the cached WebSocket stream closed (useful for testing disconnect/reconnect flows).
    pub async fn drop_connection(&self) {
        let mut guard = self.connection.lock().await;
        *guard = None;
    }
}

#[async_trait]
impl RuntimeAdapter for CodexAdapter {
    fn kind(&self) -> RuntimeKind {
        RuntimeKind::Codex
    }

    async fn launch(
        &self,
        req: RuntimeLaunchRequest,
    ) -> Result<RuntimeLaunchReceipt, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, req.runtime_kind)?;
        req.validate()?;

        {
            let cache = self.idempotency.lock().await;
            if let Some(existing) = cache.get(&req.idempotency_key).cloned() {
                if existing.execution_id != req.execution_id
                    || existing.ticket_id != req.ticket_id
                    || existing.agent_id != req.agent_id
                {
                    return Err(RuntimeError::InvalidRequest {
                        reason:
                            "idempotency_key already bound to a different execution/ticket/agent"
                                .to_string(),
                    });
                }
                return Ok(RuntimeLaunchReceipt {
                    handle: existing,
                    deduplicated: true,
                    launched_at: Utc::now(),
                    initial_status: RuntimeSessionStatus::Running,
                });
            }
        }

        let extra_secrets = req.secret_slices();
        let mcp_payload = req.mcp_bridge.as_ref().map(|bridge| {
            let env_map: serde_json::Map<String, Value> = bridge
                .to_env_pairs()
                .into_iter()
                .map(|(k, v)| (k, Value::String(v.as_str().to_string())))
                .collect();
            json!({
                "endpoint_url": bridge.endpoint_url,
                "env": env_map,
            })
        });

        let params = json!({
            "idempotency_key": req.idempotency_key,
            "execution_id": req.execution_id,
            "org_id": req.org_id,
            "goal_id": req.goal_id,
            "ticket_id": req.ticket_id,
            "agent_id": req.agent_id,
            "prompt": req.prompt,
            "working_directory": req.working_directory,
            "repository": req.repository,
            "branch": req.branch,
            "mcp_bridge": mcp_payload,
            "metadata": req.metadata,
        });

        let result = match self
            .rpc_call("thread/start", params, false, &extra_secrets)
            .await
        {
            Ok(val) => val,
            Err(RpcCallError::PostSendAmbiguous(err)) => {
                return Err(RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Codex,
                    message: err.to_string(),
                });
            }
            Err(err) => return Err(err.into_runtime_error()),
        };

        let parsed: CodexLaunchResult =
            serde_json::from_value(result).map_err(|err| RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: format!("invalid thread/start response after acceptance: {err}"),
            })?;

        let session_id = parsed
            .session_id
            .or(parsed.thread_id)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: "thread/start response missing session_id/thread_id after acceptance"
                    .to_string(),
            })?;
        validate_session_id(RuntimeKind::Codex, &session_id).map_err(|err| {
            RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: format!("thread/start returned invalid session_id: {err}"),
            }
        })?;

        let handle = RuntimeSessionHandle {
            session_id,
            execution_id: req.execution_id,
            ticket_id: req.ticket_id,
            agent_id: req.agent_id,
            host_id: req.host_id,
            runtime_kind: RuntimeKind::Codex,
            idempotency_key: req.idempotency_key.clone(),
            profile: req.profile,
        };

        let initial_status = parsed
            .status
            .map(parse_codex_status)
            .unwrap_or(RuntimeSessionStatus::Running);

        if !initial_status.is_terminal() {
            self.idempotency
                .lock()
                .await
                .insert(req.idempotency_key, handle.clone());
        }

        Ok(RuntimeLaunchReceipt {
            handle,
            deduplicated: parsed.deduplicated,
            launched_at: Utc::now(),
            initial_status,
        })
    }

    async fn poll_status(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::Codex, &handle.session_id)?;
        let params = json!({
            "session_id": handle.session_id,
            "ticket_id": handle.ticket_id,
            "execution_id": handle.execution_id,
        });

        match self
            .rpc_call("thread/status", params, false, &[])
            .await
            .map_err(RpcCallError::into_runtime_error)
        {
            Ok(val) => {
                let status = parse_status_value(val)?;
                if status.is_terminal() {
                    self.idempotency
                        .lock()
                        .await
                        .remove(&handle.idempotency_key);
                }
                Ok(status)
            }
            Err(RuntimeError::Transport { message, .. }) => {
                Ok(RuntimeSessionStatus::Disconnected { reason: message })
            }
            Err(RuntimeError::Timeout { operation, .. }) => {
                Ok(RuntimeSessionStatus::Disconnected {
                    reason: format!("codex `{operation}` timed out"),
                })
            }
            Err(err) => Err(err),
        }
    }

    async fn request_checkpoint(
        &self,
        handle: &RuntimeSessionHandle,
        reason: &str,
    ) -> Result<CheckpointAck, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::Codex, &handle.session_id)?;
        let params = json!({
            "session_id": handle.session_id,
            "ticket_id": handle.ticket_id,
            "execution_id": handle.execution_id,
            "reason": reason,
        });

        let val = self
            .rpc_call("thread/checkpoint", params, false, &[])
            .await
            .map_err(RpcCallError::into_runtime_error)?;
        let ack: CodexCheckpointResult =
            serde_json::from_value(val).map_err(|err| RuntimeError::Protocol {
                runtime: RuntimeKind::Codex,
                message: format!("invalid thread/checkpoint response: {err}"),
            })?;

        Ok(match ack.ack.as_str() {
            "accepted" => CheckpointAck::Accepted {
                checkpoint_id: ack
                    .checkpoint_id
                    .unwrap_or_else(|| format!("ckpt-{}", handle.session_id)),
            },
            "deferred" => CheckpointAck::Deferred {
                reason: ack
                    .reason
                    .unwrap_or_else(|| "runtime deferred checkpoint".to_string()),
            },
            _ => CheckpointAck::Unsupported,
        })
    }

    async fn cancel(
        &self,
        handle: &RuntimeSessionHandle,
        reason: &str,
    ) -> Result<RuntimeStopVerification, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::Codex, &handle.session_id)?;
        let params = json!({
            "session_id": handle.session_id,
            "ticket_id": handle.ticket_id,
            "execution_id": handle.execution_id,
            "reason": reason,
        });

        match self
            .rpc_call("thread/interrupt", params, false, &[])
            .await
            .map_err(RpcCallError::into_runtime_error)
        {
            Ok(val) => {
                let Ok(parsed) = serde_json::from_value::<CodexCancelResult>(val) else {
                    return Ok(RuntimeStopVerification::Unknown {
                        reason: "malformed thread/interrupt response".to_string(),
                    });
                };
                let verification = evaluate_stop_verification(
                    parsed.confirmed_stopped,
                    parsed.verification.as_deref(),
                    parsed.status.as_deref(),
                    parsed.detail,
                    "codex stop state unconfirmed",
                );
                if verification.is_confirmed_stopped() {
                    self.idempotency
                        .lock()
                        .await
                        .remove(&handle.idempotency_key);
                }
                Ok(verification)
            }
            Err(err) => Ok(RuntimeStopVerification::Unknown {
                reason: err.to_string(),
            }),
        }
    }

    async fn reattach(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::Codex, &handle.session_id)?;
        let params = json!({
            "session_id": handle.session_id,
            "ticket_id": handle.ticket_id,
            "execution_id": handle.execution_id,
        });

        match self
            .rpc_call("thread/reattach", params, true, &[])
            .await
            .map_err(RpcCallError::into_runtime_error)
        {
            Ok(val) => {
                let status = parse_status_value(val)?;
                if status.is_terminal() {
                    self.idempotency
                        .lock()
                        .await
                        .remove(&handle.idempotency_key);
                }
                Ok(status)
            }
            Err(RuntimeError::Transport { message, .. }) => {
                Ok(RuntimeSessionStatus::Disconnected { reason: message })
            }
            Err(RuntimeError::Timeout { operation, .. }) => {
                Ok(RuntimeSessionStatus::Disconnected {
                    reason: format!("codex `{operation}` timed out during reattach"),
                })
            }
            Err(err) => Err(err),
        }
    }

    async fn release_reconciled_slot(
        &self,
        execution_id: &ExecutionId,
        _agent_id: &AgentId,
        _host_id: Option<&HostId>,
    ) {
        self.idempotency
            .lock()
            .await
            .retain(|_, handle| &handle.execution_id != execution_id);
    }

    async fn on_session_rehydrated(&self, handle: &RuntimeSessionHandle) {
        self.idempotency
            .lock()
            .await
            .insert(handle.idempotency_key.clone(), handle.clone());
    }
}

#[derive(Deserialize)]
struct RpcErrorBody {
    code: i64,
    message: String,
}

#[derive(Deserialize)]
struct CodexLaunchResult {
    session_id: Option<String>,
    thread_id: Option<String>,
    #[serde(default)]
    deduplicated: bool,
    status: Option<CodexStatusWire>,
}

#[derive(Deserialize)]
struct CodexStatusWire {
    state: String,
    at: Option<DateTime<Utc>>,
    detail: Option<String>,
    checkpoint_id: Option<String>,
    summary: Option<String>,
    reason: Option<String>,
}

#[derive(Deserialize)]
struct CodexCheckpointResult {
    ack: String,
    checkpoint_id: Option<String>,
    reason: Option<String>,
}

#[derive(Deserialize)]
struct CodexCancelResult {
    verification: Option<String>,
    confirmed_stopped: Option<bool>,
    status: Option<String>,
    detail: Option<String>,
}

fn parse_status_value(val: Value) -> Result<RuntimeSessionStatus, RuntimeError> {
    let wire: CodexStatusWire =
        serde_json::from_value(val).map_err(|err| RuntimeError::Protocol {
            runtime: RuntimeKind::Codex,
            message: format!("invalid status payload: {err}"),
        })?;
    Ok(parse_codex_status(wire))
}

fn parse_codex_status(wire: CodexStatusWire) -> RuntimeSessionStatus {
    match wire.state.as_str() {
        "running" => RuntimeSessionStatus::Running,
        "heartbeat" => RuntimeSessionStatus::Heartbeat {
            at: wire.at.unwrap_or_else(Utc::now),
            detail: wire.detail,
        },
        "checkpoint_reached" => RuntimeSessionStatus::CheckpointReached {
            checkpoint_id: wire
                .checkpoint_id
                .unwrap_or_else(|| "checkpoint".to_string()),
            detail: wire.detail,
        },
        "succeeded" | "completed" => RuntimeSessionStatus::Succeeded {
            summary: wire.summary.or(wire.detail),
        },
        "failed" => RuntimeSessionStatus::Failed {
            reason: wire
                .reason
                .or(wire.detail)
                .unwrap_or_else(|| "codex execution failed".to_string()),
        },
        "cancelled" | "stopped" => RuntimeSessionStatus::Cancelled {
            reason: wire.reason.or(wire.detail),
        },
        "disconnected" => RuntimeSessionStatus::Disconnected {
            reason: wire
                .reason
                .or(wire.detail)
                .unwrap_or_else(|| "codex session disconnected".to_string()),
        },
        other => RuntimeSessionStatus::Unknown {
            reason: wire
                .reason
                .or(wire.detail)
                .unwrap_or_else(|| format!("unrecognized codex state `{other}`")),
        },
    }
}
